# SSE Consumer Demo - MVP Implementation

Demo microservice that consumes SSE events from a mock Alpaca Markets API, deduplicates them using Redis, and publishes to LocalStack SNS.

## Architecture

```
FastAPI (Mock SSE Server)
          ├→ Redis (Event Persistence: mock:events:*)
          ↓ SSE
Spring Boot Consumer
          ├→ Redis (Deduplication: event:*, Stream State: stream:state:*)
          └→ LocalStack SNS
```

### Redis Key Namespaces

The system uses Redis with separate key namespaces to avoid conflicts:

- **FastAPI Mock Server**: `mock:events:account_status`, `mock:events:trades`
  - Stores generated events in sorted sets (ULID-sorted)
  - TTL: 1 hour (enough for reconnection testing)
  - Enables event replay after FastAPI restart

- **Spring Boot Consumer**: `event:*`, `stream:state:*`
  - `event:{ulid}`: Deduplication cache (TTL: 48 hours)
  - `stream:state:{stream_type}`: Last processed event ID (persistent)
  - Used for reconnection and duplicate prevention

> 📖 For detailed persistence architecture, see [PERSISTENCE_ARCHITECTURE.md](PERSISTENCE_ARCHITECTURE.md)

## Quick Start

### 1. Start Services

You have **two options** to start the services:

#### **Option A: Automatic with Spring Boot (Recommended for Development)**

```bash
# Just run Spring Boot - it will automatically start Docker Compose services!
./gradlew bootRun
```

Spring Boot's Docker Compose support will:
- ✅ Automatically start Redis, LocalStack, and FastAPI containers
- ✅ Wait for all services to be healthy (health checks)
- ✅ Create SNS topic automatically (via LocalStack init script)
- ✅ Connect your app to the services
- ✅ Stop containers when you stop the app (or keep them running with `spring.docker.compose.lifecycle-management=start-only`)

#### **Option B: Manual with Script**

```bash
# Start all services manually
./start-infrastructure.sh

# Then run Spring Boot
./gradlew bootRun
```

This approach gives you more control and keeps services running between Spring Boot restarts.

### Services Started

The following services will be available:
- **Redis** on port 6379 (deduplication cache and stream state)
- **LocalStack** on port 4566 (SNS service with auto-created topic)
- **FastAPI Mock Server** on port 8000 (SSE endpoints)

### 2. Verify Services are Running

```bash
# Check Docker Compose services
docker-compose ps

# Test FastAPI server info and health
curl http://localhost:8000/
curl http://localhost:8000/health

# Test account status endpoint (should stream events)
curl http://localhost:8000/v1/events/accounts/status

# Test trades endpoint
curl http://localhost:8000/v2/events/trades

# Test reconnection with since_ulid parameter
curl "http://localhost:8000/v1/events/accounts/status?since_ulid=01KE90MX0DXW9NCG9HT4N2WDPW"
```

## Verification

### Automated Persistence Test

Run the test script to verify event persistence works correctly:

```bash
./test-persistence.sh
```

This script will:
1. Check service health
2. Generate test events
3. Verify events are stored in Redis
4. Restart FastAPI and verify events persist
5. Test reconnection with `since_ulid` parameter

### View Service Logs

```bash
# View all service logs
docker-compose logs -f

# View specific service logs
docker-compose logs -f fastapi-sse-mock
docker-compose logs -f redis
docker-compose logs -f localstack

# Check service status
docker-compose ps
```

### Check Redis Keys

```bash
# Check FastAPI mock event storage (1h TTL, sorted sets)
docker exec -it sse-consumer-demo-redis-1 redis-cli KEYS "mock:events:*"
docker exec -it sse-consumer-demo-redis-1 redis-cli ZRANGE "mock:events:account_status" 0 -1 WITHSCORES
docker exec -it sse-consumer-demo-redis-1 redis-cli ZRANGE "mock:events:trades" 0 5

# Check Spring Boot stream state (persistent)
docker exec -it sse-consumer-demo-redis-1 redis-cli KEYS "stream:state:*"
docker exec -it sse-consumer-demo-redis-1 redis-cli GET "stream:state:ACCOUNT_STATUS"
docker exec -it sse-consumer-demo-redis-1 redis-cli GET "stream:state:TRADES"

# Check deduplication cache (48h TTL)
docker exec -it sse-consumer-demo-redis-1 redis-cli KEYS "event:*"

# Watch all namespaces
docker exec -it sse-consumer-demo-redis-1 redis-cli KEYS "*"
```

### Check SNS Messages

```bash
# List topics
aws --endpoint-url=http://localhost:4566 sns list-topics

# Subscribe to topic (to receive messages)
aws --endpoint-url=http://localhost:4566 sns subscribe \
  --topic-arn arn:aws:sns:us-east-1:000000000000:alpaca-events \
  --protocol email \
  --notification-endpoint test@example.com
```

## Reconnection Tests

### Test 1: Spring Boot Consumer Reconnection

Test the reconnection and gap handling:

```bash
# 1. Start all services and let them run for 30 seconds
# 2. Stop the Spring Boot consumer (Ctrl+C)
# 3. Wait 10 seconds
# 4. Restart the Spring Boot consumer: ./gradlew bootRun
# 5. Check logs - should see "Reconnecting with since_ulid=..."
# 6. Verify no duplicate events in SNS
# 7. Verify stream state updated correctly in Redis
```

### Test 2: FastAPI Server Restart (Persistence Test)

Test that events are persisted and can be replayed after FastAPI restart:

```bash
# 1. Start all services and let Spring Boot consume for 60 seconds
# 2. Note the last processed event ID from Redis:
#    docker exec -it sse-consumer-demo-redis-1 redis-cli GET "stream:state:ACCOUNT_STATUS"
# 3. Stop the FastAPI container: docker-compose stop fastapi-sse-mock
# 4. Wait 5 seconds
# 5. Restart FastAPI: docker-compose start fastapi-sse-mock
# 6. Spring Boot should reconnect and resume from last event ID
# 7. Check FastAPI logs - should serve stored events from Redis first
# 8. Verify no duplicate events and no gaps in processing
```

**Key Difference**: Events are now persisted in Redis, so reconnection works even after FastAPI restarts!

## Components

### FastAPI Mock Server (4 files)
- **main.py**: FastAPI app with 2 SSE endpoints
- **models.py**: Event data models (AccountStatusEvent, TradeEvent)
- **generator.py**: Event generation (2 events/sec, ULID identifiers)
- **requirements.txt**: Dependencies

### Spring Boot Consumer (~17 Java files)

**Interfaces (5)**:
- ReactiveFilter, EventSource, EventSink, DuplicationCache, StreamState

**Domain Models (3)**:
- AccountStatusEvent, TradeEvent, StreamType

**Sources (2)**:
- AccountStatusSseClient, TradeSseClient

**Filters (2)**:
- RedisDeduplicationFilter, BusinessValidationFilter

**Cache (2)**:
- RedisDuplicationCache, RedisStreamState

**Sink (1)**:
- SnsPublisher

**Pipelines (2)**:
- AccountStatusStreamConsumer, TradeStreamConsumer

**Config (3)**:
- WebClientConfig, RedisConfig, AwsConfig

## Key Features

✅ **Reactive Streams**: Non-blocking I/O with Project Reactor
✅ **Deduplication**: Redis SET NX for atomic check-and-mark
✅ **Reconnection**: StreamState tracking with `since_ulid` query parameter
✅ **Event Persistence**: FastAPI stores events in Redis (1h TTL) for replay
✅ **Gap Handling**: Events replayed from Redis after server restarts
✅ **Separate Namespaces**: FastAPI (`mock:events:*`) and Spring Boot (`event:*`, `stream:state:*`) use different Redis keys
✅ **Pipe and Filter**: Clean separation of concerns
✅ **Clean Architecture**: Mapping at boundaries, pure domain logic

## MVP Exclusions

For the full production-ready implementation, see `ARCHITECTURE_PLAN.md`.

❌ OAuth2 authentication
❌ MapStruct for boundary mapping
❌ Dead Letter Queue (DLQ)
❌ Health checks and metrics
❌ ArchUnit architecture tests
❌ Circuit breaker patterns

## Troubleshooting

### FastAPI not streaming events
- Check health: `curl http://localhost:8000/health`
- Check container is running: `docker-compose ps`
- View logs: `docker-compose logs fastapi-sse-mock`
- Verify port 8000 is not in use: `lsof -i :8000`
- Check Redis connection in logs (should see "✅ Connected to Redis")
- Restart service: `docker-compose restart fastapi-sse-mock`

### Spring Boot can't connect to SSE
- Check application.yml has correct sse.base-url (http://localhost:8000)
- Verify FastAPI container is running: `docker-compose ps fastapi-sse-mock`
- Test SSE endpoint manually: `curl http://localhost:8000/`

### Redis connection errors
- Ensure docker-compose is running
- Check Redis is accessible on localhost:6379

### SNS publish errors
- Verify LocalStack is running on port 4566
- Check topic ARN matches in application.yml
- Ensure topic was created with aws cli command

## Stopping Services

```bash
# Stop all Docker services
docker-compose down

# Stop and remove volumes (clears Redis data)
docker-compose down -v

# Stop Spring Boot
# Press Ctrl+C in the terminal running ./gradlew bootRun
```

## Logs

Spring Boot will log:
- SSE connection events
- Event processing (deduplication, validation)
- SNS publishing
- Stream state updates
- Reconnection attempts with since_ulid parameter

Set log level in application.yml:
```yaml
logging:
  level:
    com.example.sseconsumerdemo: DEBUG
```
