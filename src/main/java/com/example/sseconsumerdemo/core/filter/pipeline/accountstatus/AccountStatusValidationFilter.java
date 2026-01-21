package com.example.sseconsumerdemo.core.filter.pipeline.accountstatus;

import com.example.sseconsumerdemo.core.domain.event.AccountStatusEvent;
import com.example.sseconsumerdemo.core.domain.port.filter.EventFilter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

/**
 * Validation filter for account status events.
 * Validates domain-specific business rules for account status changes.
 * Type-safe: only works with AccountStatusEvent.
 */
@Slf4j
@RequiredArgsConstructor
public class AccountStatusValidationFilter implements EventFilter<AccountStatusEvent> {

    /**
     * Apply business validation logic to an account status event.
     * Returns the event if valid, or empty Mono if invalid.
     *
     * @param event The account status event to validate
     * @return Mono containing the event if valid, or empty if invalid
     */
    @Override
    public Mono<AccountStatusEvent> apply(AccountStatusEvent event) {
        return validateAccountStatusEvent(event)
                .flatMap(valid -> valid ? Mono.just(event) : Mono.empty());
    }

    /**
     * Validate account status event business rules.
     *
     * @param event Account status event
     * @return Mono containing true if valid, false if invalid
     */
    private Mono<Boolean> validateAccountStatusEvent(AccountStatusEvent event) {
        // Validate required fields are present
        if (event.getEventId() == null || event.getEventId().isBlank()) {
            log.warn("Invalid account status event: missing eventId");
            return Mono.just(false);
        }

        if (event.getAccountId() == null || event.getAccountId().isBlank()) {
            log.warn("Invalid account status event: missing accountId for event {}", event.getEventId());
            return Mono.just(false);
        }

        if (event.getStatus() == null) {
            log.warn("Invalid account status event: missing status for event {}", event.getEventId());
            return Mono.just(false);
        }

        return Mono.just(true);
    }
}
