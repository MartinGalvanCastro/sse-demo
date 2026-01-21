"""Event data models for SSE mock server."""
from datetime import datetime
from enum import Enum
from typing import Any, Dict, Literal
from pydantic import BaseModel, ConfigDict, Field


class AccountStatus(str, Enum):
    """Account status values."""
    ACTIVE = "ACTIVE"
    ACCOUNT_SUSPENDED = "ACCOUNT_SUSPENDED"
    ACCOUNT_CLOSED = "ACCOUNT_CLOSED"


class TradeSide(str, Enum):
    """Trade side values."""
    BUY = "BUY"
    SELL = "SELL"


class OrderStatus(str, Enum):
    """Order status values."""
    NEW = "NEW"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"


class BaseEvent(BaseModel):
    """Base event model with common fields."""
    model_config = ConfigDict(populate_by_name=True)

    event_id: str = Field(..., alias="eventId", description="ULID event identifier")
    event_type: str = Field(..., alias="eventType", description="Event type")
    timestamp: str = Field(..., description="ISO 8601 timestamp")


class AccountStatusEvent(BaseEvent):
    """Account status event model."""
    model_config = ConfigDict(populate_by_name=True)

    event_type: Literal["account.status"] = Field(default="account.status", alias="eventType")
    account_id: str = Field(..., alias="accountId", description="Account identifier")
    status: AccountStatus = Field(..., description="Account status")
    account_blocked: bool = Field(..., alias="accountBlocked", description="Whether account is blocked")
    trading_blocked: bool = Field(..., alias="tradingBlocked", description="Whether trading is blocked")

    def to_sse_data(self) -> str:
        """Convert to SSE data format (JSON)."""
        return self.model_dump_json(by_alias=True)


class TradeEvent(BaseEvent):
    """Trade event model."""
    model_config = ConfigDict(populate_by_name=True)

    event_type: Literal["trade.executed"] = Field(default="trade.executed", alias="eventType")
    order_id: str = Field(..., alias="orderId", description="Order identifier")
    symbol: str = Field(..., description="Trading symbol")
    side: TradeSide = Field(..., description="Trade side (buy/sell)")
    qty: float = Field(..., description="Quantity")
    price: float = Field(..., description="Execution price")
    order_status: OrderStatus = Field(..., alias="orderStatus", description="Order status")

    def to_sse_data(self) -> str:
        """Convert to SSE data format (JSON)."""
        return self.model_dump_json(by_alias=True)
