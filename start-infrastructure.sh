#!/bin/bash

# Start Infrastructure Script for SSE Consumer Demo
# This script starts all required infrastructure services and creates the SNS topic

set -e

echo "🚀 Starting SSE Consumer Demo Infrastructure..."
echo ""

# Start Docker Compose services
echo "📦 Starting Docker services (Redis, LocalStack, FastAPI Mock Server)..."
docker-compose up -d

# Wait for LocalStack to be ready
echo "⏳ Waiting for LocalStack to be ready..."
sleep 5

# Create SNS topic
echo "📬 Creating SNS topic..."
aws --endpoint-url=http://localhost:4566 sns create-topic --name alpaca-events 2>/dev/null || echo "   Topic already exists"

echo ""
echo "✅ Infrastructure is ready!"
echo ""
echo "Services running:"
echo "  - Redis:        http://localhost:6379"
echo "  - LocalStack:   http://localhost:4566"
echo "  - FastAPI SSE:  http://localhost:8000"
echo ""
echo "Next steps:"
echo "  1. Test SSE endpoint: curl http://localhost:8000/"
echo "  2. Start Spring Boot:  ./gradlew bootRun"
echo ""
echo "View logs: docker-compose logs -f"
echo "Stop all:  docker-compose down"
