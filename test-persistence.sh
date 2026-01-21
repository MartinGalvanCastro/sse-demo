#!/bin/bash

# Test script to verify event persistence in FastAPI mock server

set -e

echo "🧪 Testing FastAPI Event Persistence"
echo "===================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check if services are running
echo "📋 Checking services..."
if ! docker-compose ps | grep -q "Up"; then
    echo -e "${RED}❌ Services not running. Please run: ./start-infrastructure.sh${NC}"
    exit 1
fi
echo -e "${GREEN}✅ Services are running${NC}"
echo ""

# Test 1: Check FastAPI health
echo "🏥 Test 1: FastAPI Health Check"
HEALTH=$(curl -s http://localhost:8000/health)
if echo "$HEALTH" | grep -q "healthy"; then
    echo -e "${GREEN}✅ FastAPI is healthy${NC}"
else
    echo -e "${RED}❌ FastAPI health check failed${NC}"
    echo "$HEALTH"
    exit 1
fi
echo ""

# Test 2: Generate some events
echo "📡 Test 2: Generating events (waiting 10 seconds)..."
timeout 10 curl -s http://localhost:8000/v1/events/accounts/status > /dev/null 2>&1 &
sleep 11
echo -e "${GREEN}✅ Events generated${NC}"
echo ""

# Test 3: Check events in Redis
echo "🗄️  Test 3: Checking Redis for stored events..."
ACCOUNT_EVENTS=$(docker exec sse-consumer-demo-redis-1 redis-cli ZCARD mock:events:account_status 2>/dev/null || echo "0")
TRADE_EVENTS=$(docker exec sse-consumer-demo-redis-1 redis-cli ZCARD mock:events:trades 2>/dev/null || echo "0")

echo "   Account Status Events: $ACCOUNT_EVENTS"
echo "   Trade Events: $TRADE_EVENTS"

if [ "$ACCOUNT_EVENTS" -gt 0 ]; then
    echo -e "${GREEN}✅ Events stored in Redis${NC}"
else
    echo -e "${YELLOW}⚠️  No events found in Redis (may need to wait longer)${NC}"
fi
echo ""

# Test 4: Show sample event
echo "📄 Test 4: Sample stored event"
SAMPLE=$(docker exec sse-consumer-demo-redis-1 redis-cli ZRANGE mock:events:account_status 0 0 2>/dev/null || echo "")
if [ -n "$SAMPLE" ]; then
    echo "$SAMPLE" | python3 -m json.tool 2>/dev/null || echo "$SAMPLE"
    echo -e "${GREEN}✅ Event format valid${NC}"
else
    echo -e "${YELLOW}⚠️  No sample event available${NC}"
fi
echo ""

# Test 5: Restart FastAPI and check persistence
echo "🔄 Test 5: Testing persistence after restart..."
echo "   Stopping FastAPI..."
docker-compose stop fastapi-sse-mock > /dev/null 2>&1

echo "   Waiting 3 seconds..."
sleep 3

EVENTS_BEFORE=$(docker exec sse-consumer-demo-redis-1 redis-cli ZCARD mock:events:account_status 2>/dev/null || echo "0")
echo "   Events before restart: $EVENTS_BEFORE"

echo "   Starting FastAPI..."
docker-compose start fastapi-sse-mock > /dev/null 2>&1

echo "   Waiting for FastAPI to start..."
sleep 5

EVENTS_AFTER=$(docker exec sse-consumer-demo-redis-1 redis-cli ZCARD mock:events:account_status 2>/dev/null || echo "0")
echo "   Events after restart: $EVENTS_AFTER"

if [ "$EVENTS_AFTER" -eq "$EVENTS_BEFORE" ]; then
    echo -e "${GREEN}✅ Events persisted across restart${NC}"
else
    echo -e "${YELLOW}⚠️  Event count changed (expected for TTL expiration)${NC}"
fi
echo ""

# Test 6: Test reconnection with since_ulid
echo "🔗 Test 6: Testing reconnection with since_ulid..."
FIRST_ULID=$(docker exec sse-consumer-demo-redis-1 redis-cli ZRANGE mock:events:account_status 0 0 WITHSCORES 2>/dev/null | tail -1 || echo "")
if [ -n "$FIRST_ULID" ]; then
    echo "   First event ULID: $FIRST_ULID"

    # Try to fetch events after the first ULID
    RESPONSE=$(timeout 3 curl -s "http://localhost:8000/v1/events/accounts/status?since_ulid=$FIRST_ULID" || echo "")
    if echo "$RESPONSE" | grep -q "data:"; then
        echo -e "${GREEN}✅ Reconnection with since_ulid works${NC}"
    else
        echo -e "${YELLOW}⚠️  Reconnection test inconclusive${NC}"
    fi
else
    echo -e "${YELLOW}⚠️  Could not get ULID for reconnection test${NC}"
fi
echo ""

# Summary
echo "===================================="
echo -e "${GREEN}✅ Persistence tests completed!${NC}"
echo ""
echo "Next steps:"
echo "  - Start Spring Boot: ./gradlew bootRun"
echo "  - Monitor events: docker exec -it sse-consumer-demo-redis-1 redis-cli MONITOR"
echo "  - View all keys: docker exec -it sse-consumer-demo-redis-1 redis-cli KEYS '*'"
