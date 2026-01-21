# SSE Consumer Microservice - Implementation Plan

## Overview

Build a demo microservice that consumes SSE events from Alpaca Markets API (account status + trades), deduplicates them using Redis, and publishes to LocalStack SNS.

**Guiding Principles**:
- YAGNI: Keep it simple for demo purposes
- Clean Architecture: Mapping at boundaries, pure domain logic in filters
- Pipe and Filter: Independent, self-contained filters
- Reactive Streams: Non-blocking I/O with Project Reactor (CRITICAL: All operations must be reactive - no blocking calls)

**Key Patterns**:
- Single ReactiveFilter interface for ALL filters
- Single apply method per filter encapsulating all logic
- Pipeline composition via flatMap
- Deduplication uses Redis SET NX inside apply (atomic operation)

---

## Architecture Overview

### Authentication Flow

**Spring Security OAuth2 Client (Native WebFlux Support)**:
1. OAuth2 client registration configured in application.yml with client-id, client-secret, token-uri
2. `ReactiveOAuth2AuthorizedClientManager` bean manages OAuth2 flow automatically
3. `ServerOAuth2AuthorizedClientExchangeFilterFunction` integrated into WebClient as filter
4. Token fetched automatically on first request: POST to token-uri with client credentials
5. Token cached automatically in memory by Spring Security (no manual Redis caching needed for auth)
6. Token refreshed automatically before expiration
7. WebClient requests include `Authorization: Bearer {token}` transparently

**Components**:
- **OAuth2ClientConfig**: Configures `ReactiveOAuth2AuthorizedClientManager` bean
- **WebClientConfig**: Configures WebClient with `ServerOAuth2AuthorizedClientExchangeFilterFunction`
- **DuplicationCache** (interface): Reactive cache operations for event deduplication
- **RedisDuplicationCache** (implementation): Uses ReactiveRedisTemplate for SET NX operations

**Note**: Spring Security OAuth2 Client handles token management automatically. No need for manual AuthTokenManager or TokenCache.

### Pipe and Filter Pattern

```
┌──────────────┐   ┌───────────────┐   ┌──────────────┐   ┌──────────┐
│  SSE Source  │──▶│ Deduplication │──▶│ Validation   │──▶│   SNS    │
│   (Alpaca)   │   │    Filter     │   │   Filter     │   │   Sink   │
└──────────────┘   └───────────────┘   └──────────────┘   └──────────┘
  (with token)         Domain             Domain           Output DTO
     Input DTO
```

**Flow**:
1. **Auth**: AuthTokenManager fetches token, caches in Redis (15min TTL)
2. **Source Adapter**: WebClient interceptor injects token → SSE JSON → Input DTO → Domain Event (MapStruct)
3. **Deduplication Filter**: Domain → Domain (check then mark pattern)
4. **Validation Filter**: Domain → Domain (business rules validation)
5. **Sink Adapter**: Domain Event → Output DTO → SNS JSON (MapStruct)

---

## Component Roles

### OAUTH2 CONFIGURATION (Spring Security Native)
- **OAuth2ClientConfig**:
  - Configures `ReactiveOAuth2AuthorizedClientManager` bean
  - Sets up client credentials grant flow
  - Spring Security handles token fetching, caching, and refresh automatically

- **WebClientConfig**:
  - Configures WebClient with `ServerOAuth2AuthorizedClientExchangeFilterFunction`
  - Filter automatically injects OAuth2 token into requests
  - No manual interceptor needed

### CACHE (Deduplication + Stream State)
- **DuplicationCache** (interface):
  - checkAndMark(eventId, ttl): Mono<Boolean> - Returns true if new, false if duplicate
  - Encapsulates SET NX atomic check-then-mark operation

- **RedisDuplicationCache** (implements DuplicationCache):
  - Uses ReactiveRedisTemplate for SET NX operations
  - TTL: 48 hours
  - Used by DeduplicationFilter to maintain SRP

- **StreamState** (interface):
  - getLastProcessedEventId(streamType): Mono<String> - Get last processed ULID for stream
  - updateLastProcessedEvent(streamType, eventId, timestamp): Mono<Void> - Update state
  - Used for reconnection and gap handling

- **RedisStreamState** (implements StreamState):
  - Uses ReactiveRedisTemplate for state storage
  - Key format: `stream:state:{streamType}`
  - Stores: last event ID (ULID) + timestamp
  - No TTL (persistent state)

### SOURCES (Adapters - Fetch and Map Inbound)
- **AccountStatusSseClient**: Implements `EventSource<AccountStatusEvent>`
  - Uses WebClient with OAuth2 filter (automatic token injection)
  - Fetches SSE from `/v1/events/accounts/status`
  - **Reconnection Logic**:
    - On startup/reconnect: Get last processed event ID from StreamState
    - Use `since_ulid` query parameter to resume from last processed event
    - Use buffer (last timestamp - 30 seconds) to handle clock skew
    - Deduplication filter handles any duplicate events from overlap
  - **State Updates**: After each event processed, update StreamState with event ID + timestamp
  - Maps: `AlpacaAccountStatusDto` → `AccountStatusEvent` (MapStruct)

- **TradeSseClient**: Implements `EventSource<TradeEvent>`
  - Uses WebClient with OAuth2 filter (automatic token injection)
  - Fetches SSE from `/v2/events/trades`
  - **Reconnection Logic**: Same as AccountStatusSseClient
  - **State Updates**: Same as AccountStatusSseClient
  - Maps: `AlpacaTradeDto` → `TradeEvent` (MapStruct)

### FILTERS (Pure Domain Logic)
- **RedisDeduplicationFilter**: Implements `ReactiveFilter<T>`
  - Uses DuplicationCache interface for check-and-mark operations with event ID (ULID) as key, TTL 48h
  - Maintains SRP by delegating cache operations to cache abstraction
  - Returns Mono with event if new, empty Mono if duplicate

- **BusinessValidationFilter**: Implements `ReactiveFilter<T>`
  - Validates business rules (account status enum, trade fields)
  - Returns Mono with event if valid, empty Mono if invalid

### SINKS (Adapters - Map and Publish Outbound)
- **SnsPublisher**: Implements `EventSink<T>`
  - Accepts domain events (`AccountStatusEvent`, `TradeEvent`)
  - Maps: Domain Event → `SnsMessageDto` (MapStruct)
  - Publishes to LocalStack SNS topic

### PIPELINE (Composition Layer)
- **AccountStatusStreamConsumer**: `ApplicationListener<ApplicationReadyEvent>`
  - Composes: AccountStatusSseClient → DeduplicationFilter → ValidationFilter → SnsPublisher

- **TradeStreamConsumer**: `ApplicationListener<ApplicationReadyEvent>`
  - Composes: TradeSseClient → DeduplicationFilter → ValidationFilter → SnsPublisher

---

## Data Models

### Domain Models (Pure Business Objects)
- **AccountStatusEvent**: Account status domain event
  - Fields: eventId (ULID), eventType, timestamp, accountId, status, accountBlocked, tradingBlocked

- **TradeEvent**: Trade execution domain event
  - Fields: eventId (ULID), eventType, timestamp, orderId, symbol, side, qty, price, orderStatus

### Input DTOs (External System → Domain)
- **AlpacaAccountStatusDto**: JSON representation from Alpaca SSE API
  - Mirrors Alpaca's JSON structure for account status events

- **AlpacaTradeDto**: JSON representation from Alpaca SSE API
  - Mirrors Alpaca's JSON structure for trade events

### Output DTOs (Domain → External System)
- **SnsMessageDto**: SNS message format
  - Fields: message (JSON payload), messageAttributes (event metadata)

### Enums
- **StreamType**: ACCOUNT_STATUS, TRADES

---

## Interfaces

**ReactiveFilter<T>**: Single method apply(T event) returning Mono<T>
- All filters implement this interface
- RedisDeduplicationFilter, BusinessValidationFilter, EventEnrichmentFilter

**EventSource<T>**: Single method stream() returning Flux<T>
- AccountStatusSseClient, TradeSseClient

**EventSink<T>**: Single method publish(T event) returning Mono<Void>
- SnsPublisher

**DuplicationCache**: Reactive deduplication operations
- checkAndMark(eventId, ttl): Mono<Boolean>
- Implementation: RedisDuplicationCache

**StreamState**: Reactive stream state management for reconnection
- getLastProcessedEventId(streamType): Mono<String>
- updateLastProcessedEvent(streamType, eventId, timestamp): Mono<Void>
- Implementation: RedisStreamState

---

## Pipeline Composition

**Pipeline Flow**:
- Source emits stream of domain events (Flux)
- Each filter transforms stream via flatMap calling filter.apply()
- Deduplication filter returns event or empty based on Redis check
- Validation filter returns event or empty based on business rules
- Cross-cutting concerns (metrics, logging) use doOnNext/doOnError
- After each successful publish, update StreamState with event ID + timestamp
- Sink publishes at end of pipeline

---

## Reconnection and Gap Handling

**Problem**: When SSE stream disconnects (network issues, token expiration, etc.), we need to resume without missing events.

**Solution**: Alpaca SSE API supports event replay using `since_ulid` query parameter.

**Approach**:
1. **State Tracking**: StreamState stores last processed event ID (ULID) + timestamp per stream type in Redis
2. **On Startup/Reconnection**:
   - Retrieve last processed event ID from StreamState
   - Add 30-second buffer (subtract 30s from last timestamp) to handle clock skew
   - Connect to SSE endpoint with `since_ulid={lastEventId}` query parameter
3. **Overlap Handling**: Deduplication filter prevents duplicate processing during overlap period
4. **State Updates**: After each event successfully published to SNS, update StreamState with event ID + timestamp
5. **Gap Prevention**: 30-second buffer ensures no gaps between disconnection and reconnection

**Redis Keys**:
- Stream state: `stream:state:ACCOUNT_STATUS`, `stream:state:TRADES` (persistent, no TTL)
- Deduplication: `event:{eventId}` (TTL 48h)

---

## Error Handling Strategy

### Current Approach: Logging

**Per-Filter Error Handling**:
- Each filter stage uses doOnError operator for logging
- Errors logged with context (filter name, event details, error message)
- Pipeline continues or stops based on error type

**Error Categories**:
1. **Transient Errors** (network, Redis timeout):
   - Log warning
   - Retry with backoff

2. **Validation Errors** (invalid event data):
   - Log error with event details
   - Filter out (return Mono.empty())

3. **Infrastructure Errors** (Redis down, SNS unavailable):
   - Log critical
   - Retry with exponential backoff
   - Circuit breaker pattern

### Extension: Dead Letter Queue (DLQ)

**DLQ Architecture**:
- Use onErrorResume operator to catch errors
- Send failed events to DLQ with error context
- Continue pipeline or stop based on error severity

**DLQ Implementation Options**:
1. **SNS Dead Letter Topic**:
   - Separate SNS topic for failed events
   - Includes error metadata, retry count
   - Manual replay mechanism

2. **SQS Dead Letter Queue**:
   - Failed events → SQS DLQ
   - Lambda for retry/analysis
   - Automatic expiration after N days

3. **Redis Stream** (for demo):
   - Failed events → Redis stream
   - Retry consumer processes DLQ
   - TTL-based expiration

**DLQ Event Structure**:
- Original domain event preserved
- Failure context includes: filter name, error type, error message, attempt count, timestamp

**Retry Strategy from DLQ**:
- Exponential backoff: 1m, 5m, 15m, 1h
- Max retry count: 5
- After max retries: Move to permanent failure store

### Error Handling Per Pipeline Stage

**1. Authentication** (Spring Security OAuth2 Client):
- Errors: OAuth2 endpoint unavailable, invalid client_id/client_secret (HTTP 401), token parsing failure
- Handling: Spring Security handles token errors automatically, logs errors, retries token fetch with backoff, fail fast on invalid credentials

**2. Source Adapter** (SSE Client):
- Errors: Connection timeout, token expired/invalid (401/403), invalid JSON, stream interruption
- Handling: Log connection errors, Spring Security automatically refreshes token on 401/403, retry connection with backoff, circuit breaker after N failures, track connection health metrics

**3. Deduplication Filter** (with DuplicationCache):
- Errors: Cache connection timeout, cache unavailable, check-and-mark operation failure
- Handling: DuplicationCache interface encapsulates cache operations, log cache errors, retry operation (idempotent), fallback to fail-open or fail-closed strategy, send to DLQ if cache persistently unavailable

**4. Validation Filter**:
- Errors: Invalid event data, business rule violations
- Handling: Log validation failures with event details, return empty Mono to filter out invalid events, track validation failure rate metrics, optionally send invalid events to DLQ for analysis

**5. Sink Adapter** (SNS Publisher):
- Errors: SNS throttling, network failure, serialization errors
- Handling: Log publish errors, retry with exponential backoff, send to DLQ after max retries, circuit breaker if SNS consistently fails

---

## Action Plan: When Pipeline Has 10+, 15+, 20+ Dependencies

### Scenario 1: Pipeline Has 6-10 Filter Dependencies (Warning Zone)

**Step 1**: Identify cross-cutting concerns
- Review each filter - is it transforming data or just observing?
- Move metrics, logging, auditing to doOnNext/doOnError operators
- Example: MetricsFilter → doOnNext(metricsService::record)

**Step 2**: Check filter granularity
- Are filters too fine-grained?
- Combine related validations into single filter
- Example: NullCheckFilter + RangeCheckFilter + FormatCheckFilter → InputValidationFilter with 3 internal rules

**Result**: Should reduce to 5 or fewer dependencies

---

### Scenario 2: Pipeline Has 11-15 Filter Dependencies (Critical - Must Refactor)

**Step 1**: Group filters by responsibility
- Security group: auth, authorization, audit
- Validation group: schema, business rules, data quality
- Enrichment group: lookup, calculation, metadata
- Transformation group: format, normalize, map

**Step 2**: Create composite filters for each group
- Create DataQualityComposite implementing ReactiveFilter
- Internally chains 5 data quality filters
- Inject composite instead of 5 individual filters

**Step 3**: Create sub-pipeline classes
- ValidationPipeline class (max 5 filter dependencies)
- EnrichmentPipeline class (max 5 filter dependencies)
- Main pipeline injects 2 sub-pipelines + 2 individual filters

**Result**: Main pipeline has ≤5 dependencies (2 sub-pipelines + source + sink + 1 filter)

**Folder structure changes**:
```
src/main/java/com/example/sseconsumerdemo/
├── filter/
│   ├── composite/
│   │   ├── DataQualityComposite.java
│   │   └── SecurityComposite.java
│   └── ... (individual filters)
├── pipeline/
│   ├── subpipeline/
│   │   ├── ValidationPipeline.java
│   │   └── EnrichmentPipeline.java
│   └── AccountStatusStreamConsumer.java  (injects sub-pipelines)
```

---

### Scenario 3: Pipeline Has 16-20 Filter Dependencies (Architectural Problem - Redesign)

**Step 1**: Split into pipeline stages with intermediate storage
- Stage 1 (Ingestion): source → dedup → Redis Stream (raw events)
- Stage 2 (Processing): Redis Stream → validation → enrichment → Redis Stream (processed events)
- Stage 3 (Distribution): Redis Stream → routing → SNS

**Step 2**: Create independent pipeline applications
- AccountStatusIngestionPipeline (separate class, max 5 dependencies)
- AccountStatusProcessingPipeline (separate class, max 5 dependencies)
- AccountStatusDistributionPipeline (separate class, max 5 dependencies)

**Step 3**: Use intermediate event store
- Stage 1 publishes to Redis Stream "raw-account-status"
- Stage 2 consumes from "raw-account-status", publishes to "processed-account-status"
- Stage 3 consumes from "processed-account-status", publishes to SNS

**Result**: 3 independent pipelines, each with ≤5 dependencies

**Folder structure changes**:
```
src/main/java/com/example/sseconsumerdemo/
├── pipeline/
│   ├── ingestion/
│   │   ├── AccountStatusIngestionPipeline.java
│   │   └── TradeIngestionPipeline.java
│   ├── processing/
│   │   ├── AccountStatusProcessingPipeline.java
│   │   └── TradeProcessingPipeline.java
│   └── distribution/
│       ├── AccountStatusDistributionPipeline.java
│       └── TradeDistributionPipeline.java
```

---

### Scenario 4: Pipeline Has 20+ Filter Dependencies (Critical Design Flaw)

**This indicates fundamental architectural problem. DO NOT attempt to fix with workarounds.**

**Required Action**: Schedule architecture review meeting
- Pipeline has too many responsibilities
- Likely violating Single Responsibility Principle
- May need to split into separate microservices
- Review business requirements - are all filters necessary?

**NOT ALLOWED**:
- ❌ Using @Configuration to hide dependencies
- ❌ Using @Order with List injection
- ❌ Framework tricks to bypass limit
- ❌ Increasing ArchUnit limit

**Allowed**:
- ✅ Splitting into multiple microservices
- ✅ Using message broker between stages
- ✅ Redesigning domain model
- ✅ Questioning business requirements

---

## Folder Structure

```
src/main/java/com/example/sseconsumerdemo/
├── adapter/
│   ├── ReactiveFilter.java
│   ├── EventSource.java
│   └── EventSink.java
│
├── model/
│   ├── domain/
│   │   ├── AccountStatusEvent.java
│   │   ├── TradeEvent.java
│   │   └── StreamType.java
│   └── dto/
│       ├── input/
│       │   ├── AlpacaAccountStatusDto.java
│       │   └── AlpacaTradeDto.java
│       └── output/
│           └── SnsMessageDto.java
│
├── cache/
│   ├── DuplicationCache.java (interface)
│   ├── RedisDuplicationCache.java (implementation)
│   ├── StreamState.java (interface)
│   └── RedisStreamState.java (implementation)
│
├── source/
│   ├── AccountStatusSseClient.java
│   └── TradeSseClient.java
│
├── mapper/
│   ├── AccountStatusMapper.java
│   ├── TradeMapper.java
│   └── SnsMessageMapper.java
│
├── filter/
│   ├── RedisDeduplicationFilter.java
│   ├── BusinessValidationFilter.java
│   └── EventEnrichmentFilter.java
│
├── sink/
│   └── SnsPublisher.java
│
├── pipeline/
│   ├── AccountStatusStreamConsumer.java
│   └── TradeStreamConsumer.java
│
├── config/
│   ├── AlpacaConfig.java
│   ├── AwsConfig.java
│   ├── RedisConfig.java
│   ├── OAuth2ClientConfig.java (ReactiveOAuth2AuthorizedClientManager bean)
│   └── WebClientConfig.java (WebClient with OAuth2 filter)
│
├── health/
│   └── StreamHealthIndicator.java
│
└── SseConsumerDemoApplication.java

src/main/resources/
├── application.yml (includes OAuth2 client registration)
└── (MapStruct generated mappers in target/)

Total: ~21 Java files
Interfaces: 5 (ReactiveFilter, EventSource, EventSink, DuplicationCache, StreamState)
```

---

## Dependencies

### Required
- spring-boot-starter-webflux (reactive streams, WebClient)
- spring-boot-starter-oauth2-client (native OAuth2 client credentials flow with WebClient)
- spring-boot-starter-data-redis-reactive (ReactiveRedisTemplate for deduplication cache)
- spring-boot-starter-actuator (health checks)
- AWS SDK v2 for SNS (LocalStack)
- MapStruct (boundary mapping)
- Jackson (JSON serialization)
- Lombok (boilerplate reduction)

### MapStruct Configuration
- Implementation: org.mapstruct:mapstruct:1.5.5.Final
- Annotation Processor: org.mapstruct:mapstruct-processor:1.5.5.Final
- Lombok Integration: org.projectlombok:lombok-mapstruct-binding:0.2.0

---

## Configuration

### application.yml
- Spring Security OAuth2 Client Registration:
  - registration-id: alpaca
  - client-id: ${ALPACA_CLIENT_ID}
  - client-secret: ${ALPACA_CLIENT_SECRET}
  - authorization-grant-type: client_credentials
  - scope: (empty for Alpaca)
  - provider: alpaca
  - token-uri: https://authx.alpaca.markets/v1/oauth2/token (or sandbox variant)

- Alpaca API:
  - SSE stream base URL: https://api.alpaca.markets or https://paper-api.alpaca.markets
  - SSE stream endpoints: /v1/events/accounts/status, /v2/events/trades

- AWS SNS: LocalStack endpoint (localhost:4566), topic ARN, region

- Spring Redis:
  - Host: localhost
  - Port: 6379
  - ReactiveRedisTemplate configuration

### compose.yaml
- Redis service: Latest image, port 6379
- LocalStack service: Latest image, port 4566, SNS service enabled

---

## Implementation Phases

### Phase 1: Foundation
- Interfaces (EventSource, ReactiveFilter, EventSink, DuplicationCache, StreamState)
- Domain models (AccountStatusEvent, TradeEvent)
- Input/Output DTOs
- Configuration classes (AlpacaConfig, AwsConfig, RedisConfig)

### Phase 2: OAuth2 Configuration (Spring Security Native)
- OAuth2ClientConfig (ReactiveOAuth2AuthorizedClientManager bean for client credentials flow)
- WebClientConfig (WebClient with ServerOAuth2AuthorizedClientExchangeFilterFunction)
- application.yml (OAuth2 client registration for Alpaca)

### Phase 3: Cache Access Layer
- RedisDuplicationCache (implements DuplicationCache using ReactiveRedisTemplate, 48h TTL)
- RedisStreamState (implements StreamState using ReactiveRedisTemplate, persistent)
- RedisConfig (configure ReactiveRedisTemplate with serializers)

### Phase 4: Adapters
- Source adapters (AccountStatusSseClient, TradeSseClient)
  - OAuth2-enabled WebClient for authentication
  - Reconnection logic with `since_ulid` query parameter
  - StreamState integration for resumption
- Sink adapter (SnsPublisher)
- MapStruct mappers (boundary mapping)

### Phase 5: Filters
- DeduplicationFilter (uses DuplicationCache interface for check-and-mark with ULID, TTL 48h)
- ValidationFilter (example of extensibility)

### Phase 6: Pipeline
- AccountStatusStreamConsumer (composition)
- TradeStreamConsumer (composition)
- ApplicationListener integration

### Phase 7: Observability
- StreamHealthIndicator
- Actuator endpoints

---

## Verification Plan

### Local Demo
1. Start infrastructure: `docker-compose up -d`
2. Create SNS topic: `aws --endpoint-url=http://localhost:4566 sns create-topic --name alpaca-events`
3. Run application: `./gradlew bootRun`
4. Verify streams start (check logs)
5. Verify deduplication (Redis CLI: `KEYS event:*`)
6. Health check: `curl http://localhost:8080/actuator/health`

### Checklist
- [ ] OAuth2 client registration loaded from application.yml (check logs)
- [ ] OAuth2 token fetched automatically on first SSE request (check logs for Spring Security OAuth2 messages)
- [ ] WebClient with OAuth2 filter injects token transparently (check logs)
- [ ] Both streams start on application ready
- [ ] StreamState keys created in Redis: `GET stream:state:ACCOUNT_STATUS`, `GET stream:state:TRADES`
- [ ] Input DTOs deserialized from SSE JSON
- [ ] MapStruct mapping: DTO → Domain at source
- [ ] DeduplicationFilter.apply(): single method with DuplicationCache check-and-mark
- [ ] Pipeline calls `.flatMap(deduplicationFilter::apply)` ONCE
- [ ] ValidationFilter.apply(): business rules validation
- [ ] Pipeline calls `.flatMap(validationFilter::apply)` ONCE
- [ ] MapStruct mapping: Domain → DTO at sink
- [ ] SNS messages published to LocalStack
- [ ] Redis SET NX keys created for deduplication with ULID (TTL 48h): `KEYS event:*`
- [ ] StreamState updated after each event: `GET stream:state:ACCOUNT_STATUS` shows last processed event ID
- [ ] Health endpoint returns UP
- [ ] Token automatically refreshed before expiration (check logs after 15min)
- [ ] **Reconnection test**: Kill stream, verify reconnection with `since_ulid` parameter in logs
- [ ] **Gap handling test**: Verify no duplicate events processed during reconnection overlap
- [ ] Graceful shutdown (Ctrl+C)
