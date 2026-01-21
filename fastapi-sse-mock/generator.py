"""Event generation logic for SSE mock server with Redis persistence."""
import asyncio
import json
import random
from datetime import datetime, UTC
from typing import AsyncGenerator, Optional
from ulid import ULID
import redis.asyncio as redis

from models import (
    AccountStatusEvent,
    AccountStatus,
    TradeEvent,
    TradeSide,
    OrderStatus,
)


class EventGenerator:
    """Generates mock events with ULID identifiers and persists them to Redis."""

    # Redis key prefixes for event storage (separate from Spring Boot app)
    ACCOUNT_STATUS_KEY = "mock:events:account_status"
    TRADES_KEY = "mock:events:trades"

    # TTL for events in Redis (1 hour - enough for reconnection testing)
    EVENT_TTL = 3600

    # Sample data for event generation
    ACCOUNT_IDS = ["ACC001", "ACC002", "ACC003", "ACC004", "ACC005"]
    SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "NVDA", "META"]

    def __init__(self, redis_client: redis.Redis, events_per_second: float = 2.0):
        """
        Initialize event generator.

        Args:
            redis_client: Redis client for event persistence
            events_per_second: Number of events to generate per second
        """
        self.redis = redis_client
        self.events_per_second = events_per_second
        self.interval = 1.0 / events_per_second

    async def _store_event(self, key: str, event_id: str, event_data: dict) -> None:
        """
        Store event in Redis sorted set.
        Uses ULID timestamp as score for chronological ordering.

        Args:
            key: Redis key (ACCOUNT_STATUS_KEY or TRADES_KEY)
            event_id: ULID event identifier
            event_data: Event data as dictionary
        """
        # Store in sorted set with ULID timestamp as numeric score
        # ULID.from_str() converts string to ULID, then .timestamp property gives us a float
        ulid_obj = ULID.from_str(event_id)
        score = ulid_obj.timestamp  # Get Unix timestamp as float (property, not method)

        await self.redis.zadd(
            key,
            {json.dumps(event_data): score}
        )
        # Set TTL on the sorted set
        await self.redis.expire(key, self.EVENT_TTL)

    async def _get_events_since(
        self, key: str, since_ulid: Optional[str] = None
    ) -> list[dict]:
        """
        Get events from Redis sorted set after a given ULID.

        Args:
            key: Redis key
            since_ulid: Optional ULID to filter events (only return events after this)

        Returns:
            List of event dictionaries
        """
        if since_ulid:
            # Convert ULID to timestamp for score comparison
            ulid_obj = ULID.from_str(since_ulid)
            min_score = ulid_obj.timestamp  # Get Unix timestamp as float (property, not method)

            # Get events with timestamp > min_score (exclusive)
            # ZRANGEBYSCORE with '(' prefix means exclusive
            results = await self.redis.zrangebyscore(
                key,
                f"({min_score}",  # Exclusive lower bound
                "+inf"  # No upper bound
            )
        else:
            # Get all events
            results = await self.redis.zrange(key, 0, -1)

        return [json.loads(event) for event in results]

    async def generate_account_status_events(
        self, since_ulid: Optional[str] = None
    ) -> AsyncGenerator[AccountStatusEvent, None]:
        """
        Generate account status events as SSE stream.
        First yields stored events from Redis, then generates new ones.

        Args:
            since_ulid: Optional ULID to filter events (only return events after this ULID)

        Yields:
            AccountStatusEvent objects
        """
        # First, yield any existing events from Redis
        stored_events = await self._get_events_since(self.ACCOUNT_STATUS_KEY, since_ulid)
        for event_data in stored_events:
            yield AccountStatusEvent(**event_data)
            await asyncio.sleep(0.1)  # Small delay between stored events

        # Then generate new events
        while True:
            # Generate event with ULID
            event_ulid = ULID()
            event_id = str(event_ulid)

            # Generate random account status event
            event = AccountStatusEvent(
                event_id=event_id,
                timestamp=datetime.now(UTC).isoformat(),
                account_id=random.choice(self.ACCOUNT_IDS),
                status=random.choice(list(AccountStatus)),
                account_blocked=random.choice([True, False]),
                trading_blocked=random.choice([True, False]),
            )

            # Store in Redis
            await self._store_event(
                self.ACCOUNT_STATUS_KEY,
                event_id,
                event.model_dump(by_alias=True)
            )

            yield event
            await asyncio.sleep(self.interval)

    async def generate_trade_events(
        self, since_ulid: Optional[str] = None
    ) -> AsyncGenerator[TradeEvent, None]:
        """
        Generate trade events as SSE stream.
        First yields stored events from Redis, then generates new ones.

        Args:
            since_ulid: Optional ULID to filter events (only return events after this ULID)

        Yields:
            TradeEvent objects
        """
        # First, yield any existing events from Redis
        stored_events = await self._get_events_since(self.TRADES_KEY, since_ulid)
        for event_data in stored_events:
            yield TradeEvent(**event_data)
            await asyncio.sleep(0.1)  # Small delay between stored events

        # Then generate new events
        while True:
            # Generate event with ULID
            event_ulid = ULID()
            event_id = str(event_ulid)

            # Generate random trade event
            symbol = random.choice(self.SYMBOLS)
            side = random.choice(list(TradeSide))
            qty = round(random.uniform(1, 100), 2)
            price = round(random.uniform(100, 500), 2)

            event = TradeEvent(
                event_id=event_id,
                timestamp=datetime.now(UTC).isoformat(),
                order_id=f"ORD-{int(event_ulid.timestamp)}",
                symbol=symbol,
                side=side,
                qty=qty,
                price=price,
                order_status=random.choice(list(OrderStatus)),
            )

            # Store in Redis
            await self._store_event(
                self.TRADES_KEY,
                event_id,
                event.model_dump(by_alias=True)
            )

            yield event
            await asyncio.sleep(self.interval)
