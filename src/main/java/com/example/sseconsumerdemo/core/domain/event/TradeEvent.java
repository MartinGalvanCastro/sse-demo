package com.example.sseconsumerdemo.core.domain.event;

import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Domain event representing trade execution.
 * Immutable value object for trade events.
 */
@Value
@Builder
@Jacksonized
public class TradeEvent {

    /**
     * Event identifier (ULID format).
     */
    String eventId;

    /**
     * Event type identifier.
     */
    String eventType;

    /**
     * Event timestamp.
     */
    Instant timestamp;

    /**
     * Order identifier.
     */
    String orderId;

    /**
     * Trading symbol (e.g., AAPL, GOOGL).
     */
    String symbol;

    /**
     * Trade side (buy/sell).
     */
    TradeSide side;

    /**
     * Quantity traded.
     */
    BigDecimal qty;

    /**
     * Execution price.
     */
    BigDecimal price;

    /**
     * Order status after trade.
     */
    OrderStatus orderStatus;

    /**
     * Trade side enumeration.
     */
    public enum TradeSide {
        BUY,
        SELL
    }

    /**
     * Order status enumeration.
     */
    public enum OrderStatus {
        NEW,
        PARTIALLY_FILLED,
        FILLED,
        CANCELED,
        REJECTED
    }
}
