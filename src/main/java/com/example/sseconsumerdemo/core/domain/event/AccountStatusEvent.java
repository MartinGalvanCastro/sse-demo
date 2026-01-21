package com.example.sseconsumerdemo.core.domain.event;

import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

import java.time.Instant;

/**
 * Domain event representing account status change.
 * Immutable value object for account status events.
 */
@Value
@Builder
@Jacksonized
public class AccountStatusEvent {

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
     * Account identifier.
     */
    String accountId;

    /**
     * Account status.
     */
    AccountStatus status;

    /**
     * Whether account is blocked.
     */
    boolean accountBlocked;

    /**
     * Whether trading is blocked.
     */
    boolean tradingBlocked;

    /**
     * Account status enumeration.
     */
    public enum AccountStatus {
        ACTIVE,
        ACCOUNT_SUSPENDED,
        ACCOUNT_CLOSED
    }
}
