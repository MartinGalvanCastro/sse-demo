# Event Persistence Architecture

## Problem Statement

Initially, the FastAPI mock server generated events on-the-fly with ULIDs. This created a problem:

1. **Ephemeral Events**: When FastAPI restarted, all previous events were lost
2. **Broken Reconnection**: Spring Boot's stored `last_event_id` became meaningless after FastAPI restart
3. **Gap Detection Failure**: The `since_ulid` parameter couldn't work because events didn't exist

## Solution: Redis-Based Event Persistence

### Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                          Redis                                  │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  FastAPI Namespace (mock:events:*)                            │
│  ├─ mock:events:account_status (Sorted Set, TTL: 1h)          │
│  │  └─ Score: ULID (lexicographically sorted)                 │
│  │     Member: JSON event data                                 │
│  └─ mock:events:trades (Sorted Set, TTL: 1h)                  │
│     └─ Score: ULID (lexicographically sorted)                 │
│        Member: JSON event data                                 │
│                                                                 │
│  Spring Boot Namespace (event:*, stream:state:*)              │
│  ├─ event:{ulid} (String, TTL: 48h) - Deduplication          │
│  └─ stream:state:{stream_type} (String, No TTL) - State      │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### FastAPI Event Flow

1. **Generate Event**: Create event with ULID identifier
2. **Store in Redis**: `ZADD mock:events:{type} {ulid} {json_data}`
3. **Set TTL**: Events expire after 1 hour (configurable)
4. **Stream to Client**: Emit event via SSE

### SSE Reconnection Flow

When a client reconnects with `?since_ulid=ABC123`:

1. **Fetch Stored Events**:
   ```python
   ZRANGEBYSCORE mock:events:account_status (ABC123 +inf
   ```
   - Returns all events with ULID > ABC123
   - Sorted chronologically by ULID

2. **Replay Events**: Stream stored events first (with small delay)

3. **Continue Live Stream**: After replay, generate new events in real-time

### Why Redis Sorted Sets?

- **ULID as Score**: ULIDs are lexicographically sortable by timestamp
- **Efficient Range Queries**: `ZRANGEBYSCORE` retrieves events after a specific ULID
- **Automatic Ordering**: Redis maintains chronological order
- **Memory Efficient**: TTL prevents unbounded growth

## Key Benefits

✅ **Survives Restarts**: Events persist across FastAPI container restarts
✅ **Gap-Free Reconnection**: Clients can resume from any point in the last hour
✅ **Namespace Isolation**: FastAPI and Spring Boot use separate Redis keys
✅ **Automatic Cleanup**: 1-hour TTL prevents memory leaks
✅ **Realistic Testing**: Mimics production SSE servers that buffer events

## Redis Key Design

### FastAPI Keys (Event Storage)

```
mock:events:account_status   → Sorted Set of account status events
mock:events:trades           → Sorted Set of trade events
```

**Structure**:
- Type: Sorted Set (ZSET)
- Score: ULID string (e.g., "01KE90MX0DXW9NCG9HT4N2WDPW")
- Member: JSON event data
- TTL: 3600 seconds (1 hour)

### Spring Boot Keys (Consumer State)

```
event:{ulid}                → Deduplication flag
stream:state:ACCOUNT_STATUS → Last processed event ID + timestamp
stream:state:TRADES         → Last processed event ID + timestamp
```

**Structure**:
- Deduplication: String (value: "1", TTL: 48 hours)
- Stream State: String (JSON with eventId + timestamp, no TTL)

## Example: Reconnection Scenario

### Initial State

```
Redis:
  mock:events:account_status:
    - 01KE90MX01: {"event_id": "01KE90MX01", "status": "ACTIVE", ...}
    - 01KE90MX02: {"event_id": "01KE90MX02", "status": "SUSPENDED", ...}
    - 01KE90MX03: {"event_id": "01KE90MX03", "status": "ACTIVE", ...}
```

### Client Disconnects

Spring Boot stores: `stream:state:ACCOUNT_STATUS = {"eventId": "01KE90MX02", ...}`

### FastAPI Restarts

Events still in Redis (within 1-hour TTL)

### Client Reconnects

1. Spring Boot reads last event: "01KE90MX02"
2. Connects with: `GET /v1/events/accounts/status?since_ulid=01KE90MX02`
3. FastAPI queries: `ZRANGEBYSCORE mock:events:account_status (01KE90MX02 +inf`
4. Returns: Event 01KE90MX03 (stored), then continues with new events
5. **No gaps, no duplicates!**

## Configuration

### FastAPI (generator.py)

```python
EVENT_TTL = 3600  # 1 hour in seconds
```

### Redis Connection (main.py)

```python
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
```

### Docker Compose

```yaml
fastapi-sse-mock:
  environment:
    - REDIS_HOST=redis
    - REDIS_PORT=6379
  depends_on:
    - redis
```

## Testing Persistence

```bash
# 1. Start services
docker-compose up -d

# 2. Let FastAPI generate events for 30 seconds
sleep 30

# 3. Check events in Redis
docker exec -it sse-consumer-demo-redis-1 redis-cli \
  ZRANGE mock:events:account_status 0 -1 WITHSCORES

# 4. Restart FastAPI
docker-compose restart fastapi-sse-mock

# 5. Events still there!
docker exec -it sse-consumer-demo-redis-1 redis-cli \
  ZRANGE mock:events:account_status 0 -1 WITHSCORES

# 6. Reconnect Spring Boot - it resumes from last event
```

## Performance Considerations

- **Memory Usage**: 1-hour TTL with 2 events/sec = ~7,200 events max
- **Event Size**: ~500 bytes per event = ~3.6 MB per stream max
- **Query Performance**: `ZRANGEBYSCORE` is O(log(N)+M) where M = results
- **Scalability**: For production, consider Redis Streams or Kafka

## Future Enhancements

1. **Configurable TTL**: Environment variable for event retention
2. **Event Trimming**: Keep last N events instead of time-based TTL
3. **Multiple Shards**: Partition by account ID or symbol for scalability
4. **Compression**: Compress JSON events to reduce memory
5. **Persistence**: Enable Redis AOF/RDB for crash recovery
