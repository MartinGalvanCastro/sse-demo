# SSE Consumer Demo - MVP Plan

## Overview

Build a minimal viable demo with:
1. **Python FastAPI**: Mock SSE server (2 endpoints)
2. **Java Spring Boot**: Consume SSE, deduplicate (Redis), publish to SNS

---

## Architecture

```
FastAPI (Mock) ──SSE──▶ Spring Boot ──SNS──▶ LocalStack
                            │
                            ▼
                          Redis
```

---

## Python FastAPI (Mock SSE Server)

**Endpoints**:
- `GET /v1/events/accounts/status?since_ulid=<ULID>` - Account status events
- `GET /v2/events/trades?since_ulid=<ULID>` - Trade events

**Event Fields**:
- event_id (ULID), event_type, timestamp, payload

**Reconnection Support (`since_ulid` parameter)**:
- If `since_ulid` provided: Filter events where event_id > since_ulid
- If not provided: Stream all events from current time
- Demonstrates event replay for reconnection

**Files** (4):
```
fastapi-sse-mock/
├── main.py          # FastAPI app, 2 SSE endpoints with since_ulid filtering
├── models.py        # Event data models
├── generator.py     # Event generation (2/sec, ULID)
└── requirements.txt # fastapi, uvicorn, ulid-py
```

---

## Java Spring Boot (SSE Consumer)

**Interfaces** (4):
- `ReactiveFilter<T>`: `Mono<T> apply(T event)`
- `EventSource<T>`: `Flux<T> stream()`
- `DuplicationCache`: `Mono<Boolean> checkAndMark(String eventId, Duration ttl)`
- `StreamState`: `Mono<String> getLastEventId(StreamType)`, `Mono<Void> updateLastEventId(StreamType, String)`

**Classes** (~13):
- Models: AccountStatusEvent, TradeEvent, StreamType
- Sources: AccountStatusSseClient, TradeSseClient (use StreamState for `since_ulid` on reconnect)
- Filters: RedisDeduplicationFilter, BusinessValidationFilter
- Cache: RedisDuplicationCache, RedisStreamState
- Sink: SnsPublisher
- Pipelines: AccountStatusStreamConsumer, TradeStreamConsumer (update StreamState after each event)
- Config: WebClientConfig

**Total**: ~17 Java files

---

## Folder Structure

**Java**:
```
src/main/java/com/example/sseconsumerdemo/
├── adapter/         # ReactiveFilter, EventSource, DuplicationCache, StreamState
├── model/           # AccountStatusEvent, TradeEvent, StreamType
├── source/          # SSE clients (use StreamState for reconnection)
├── filter/          # Deduplication, Validation
├── cache/           # RedisDuplicationCache, RedisStreamState
├── sink/            # SnsPublisher
├── pipeline/        # Stream consumers (update StreamState)
└── config/          # WebClientConfig
```

**MVP Exclusions**:
- ❌ OAuth2, MapStruct, DLQ, Health checks, ArchUnit, Circuit breaker

---

## Dependencies

**Python**: fastapi, uvicorn, ulid-py

**Java**: spring-boot-starter-webflux, spring-boot-starter-data-redis-reactive, aws-sdk-sns, lombok

**Infrastructure**: Redis (6379), LocalStack SNS (4566)

---

## Configuration

**application.yml**:
- SSE base URL: http://localhost:8000
- Redis: localhost:6379
- SNS: http://localhost:4566 (LocalStack)

**compose.yaml**: Redis + LocalStack services

---

## Implementation Steps

1. **FastAPI**: Event models → Event generator (ULID, 2/sec) → 2 SSE endpoints with `since_ulid` filtering
2. **Java Foundation**: Interfaces (ReactiveFilter, EventSource, DuplicationCache, StreamState) → Domain models → WebClientConfig
3. **Java Cache**: RedisDuplicationCache + RedisStreamState (both use ReactiveRedisTemplate)
4. **Java Sources**: SSE clients (get last event ID from StreamState, use `since_ulid` parameter on connect)
5. **Java Filters**: Deduplication filter → Validation filter
6. **Java Sink**: SnsPublisher (LocalStack SNS)
7. **Java Pipelines**: Wire everything (Source → Filters → Sink, update StreamState after each event)
8. **E2E Test**: docker-compose up → FastAPI → Spring Boot → Verify flow + reconnection

---

## Verification

**Commands**:
```bash
# 1. Infrastructure
docker-compose up -d
aws --endpoint-url=http://localhost:4566 sns create-topic --name alpaca-events

# 2. FastAPI
cd fastapi-sse-mock && uvicorn main:app --reload

# 3. Test SSE + reconnection
curl http://localhost:8000/v1/events/accounts/status
curl http://localhost:8000/v1/events/accounts/status?since_ulid=01KE90MX0DXW9NCG9HT4N2WDPW

# 4. Java
./gradlew bootRun

# 5. Verify
redis-cli KEYS event:*
aws --endpoint-url=http://localhost:4566 sns list-subscriptions
```

**Checklist**:
- [ ] Both SSE endpoints streaming (2/sec)
- [ ] `since_ulid` parameter filters events correctly
- [ ] Java connects to both streams
- [ ] StreamState tracked in Redis (KEYS stream:state:*)
- [ ] Redis deduplication working (KEYS event:*)
- [ ] SNS messages published
- [ ] No duplicates in SNS
- [ ] Reconnection test: Kill Java app, restart, resumes from last event ID

**Timeline**: ~5-6 hours total

---

## Specialized Agents for Implementation

**Phase 1 - FastAPI Mock Server**:
- Use `python-development:fastapi-pro` for building SSE endpoints with async patterns

**Phase 2 - Java Spring Boot Foundation**:
- Use `backend-development:backend-architect` for reviewing architecture and reactive patterns

**Phase 3 - Implementation & Testing**:
- Use `unit-testing:test-automator` for writing tests
- Use `code-review-ai:code-reviewer` for final code review
