"""FastAPI mock SSE server for Alpaca-like events with Redis persistence."""
import os
from typing import Optional
from contextlib import asynccontextmanager
from fastapi import FastAPI, Query
from fastapi.responses import StreamingResponse
import redis.asyncio as redis

from generator import EventGenerator
from models import AccountStatusEvent, TradeEvent


# Redis connection settings
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

# Global event generator instance
event_generator: Optional[EventGenerator] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Lifespan context manager for FastAPI app.
    Initializes Redis client and event generator on startup.
    """
    global event_generator

    # Initialize Redis client
    redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_connect_timeout=5
    )

    # Test Redis connection
    try:
        await redis_client.ping()
        print(f"✅ Connected to Redis at {REDIS_HOST}:{REDIS_PORT}")
    except Exception as e:
        print(f"❌ Failed to connect to Redis: {e}")
        raise

    # Initialize event generator (2 events per second)
    event_generator = EventGenerator(redis_client, events_per_second=2.0)
    print("✅ Event generator initialized")

    yield

    # Cleanup
    await redis_client.close()
    print("✅ Redis connection closed")


app = FastAPI(
    title="Alpaca SSE Mock Server",
    description="Mock SSE server for account status and trade events with ULID-based reconnection and Redis persistence",
    version="2.0.0",
    lifespan=lifespan
)


async def format_sse(event_type: str, data: str) -> str:
    """
    Format event as Server-Sent Event.

    Args:
        event_type: SSE event type
        data: Event data (JSON string)

    Returns:
        Formatted SSE message
    """
    return f"event: {event_type}\ndata: {data}\n\n"


async def account_status_stream(since_ulid: Optional[str] = None):
    """
    Generate SSE stream for account status events.
    Serves stored events from Redis first, then generates new ones.

    Args:
        since_ulid: Optional ULID to resume from
    """
    async for event in event_generator.generate_account_status_events(since_ulid):
        yield await format_sse("account.status", event.to_sse_data())


async def trade_stream(since_ulid: Optional[str] = None):
    """
    Generate SSE stream for trade events.
    Serves stored events from Redis first, then generates new ones.

    Args:
        since_ulid: Optional ULID to resume from
    """
    async for event in event_generator.generate_trade_events(since_ulid):
        yield await format_sse("trade.executed", event.to_sse_data())


@app.get("/v1/events/accounts/status")
async def account_status_events(
    since_ulid: Optional[str] = Query(
        None,
        description="Resume stream from events after this ULID (for reconnection)",
    )
):
    """
    SSE endpoint for account status events.

    Supports reconnection via `since_ulid` query parameter.
    Events are persisted in Redis and can be replayed after server restart.
    New events are generated at 2 events/second with ULID identifiers.

    Args:
        since_ulid: Optional ULID to filter events (only return events after this)

    Returns:
        Server-Sent Events stream
    """
    return StreamingResponse(
        account_status_stream(since_ulid),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Disable buffering in nginx
        },
    )


@app.get("/v2/events/trades")
async def trade_events(
    since_ulid: Optional[str] = Query(
        None,
        description="Resume stream from events after this ULID (for reconnection)",
    )
):
    """
    SSE endpoint for trade events.

    Supports reconnection via `since_ulid` query parameter.
    Events are persisted in Redis and can be replayed after server restart.
    New events are generated at 2 events/second with ULID identifiers.

    Args:
        since_ulid: Optional ULID to filter events (only return events after this)

    Returns:
        Server-Sent Events stream
    """
    return StreamingResponse(
        trade_stream(since_ulid),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Disable buffering in nginx
        },
    )


@app.get("/")
async def root():
    """Root endpoint with API information."""
    return {
        "service": "Alpaca SSE Mock Server",
        "version": "2.0.0",
        "endpoints": {
            "account_status": "/v1/events/accounts/status",
            "trades": "/v2/events/trades",
        },
        "features": {
            "reconnection": "Use ?since_ulid=<ULID> to resume from specific event",
            "persistence": "Events stored in Redis with 1-hour TTL",
            "replay": "Reconnection works even after server restart"
        },
        "rate": "2 events per second",
        "redis": {
            "host": REDIS_HOST,
            "port": REDIS_PORT,
            "key_prefix": "mock:events:"
        }
    }


@app.get("/health")
async def health():
    """Health check endpoint."""
    try:
        await event_generator.redis.ping()
        return {"status": "healthy", "redis": "connected"}
    except Exception as e:
        return {"status": "unhealthy", "redis": "disconnected", "error": str(e)}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info",
    )
