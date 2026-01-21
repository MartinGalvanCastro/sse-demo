package com.example.sseconsumerdemo.core.filter.pipeline.trade;

import com.example.sseconsumerdemo.core.domain.event.TradeEvent;
import com.example.sseconsumerdemo.core.domain.port.filter.EventFilter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;

/**
 * Validation filter for trade events.
 * Validates domain-specific business rules for trade executions.
 * Type-safe: only works with TradeEvent.
 */
@Slf4j
@RequiredArgsConstructor
public class TradeValidationFilter implements EventFilter<TradeEvent> {

    /**
     * Apply business validation logic to a trade event.
     * Returns the event if valid, or empty Mono if invalid.
     *
     * @param event The trade event to validate
     * @return Mono containing the event if valid, or empty if invalid
     */
    @Override
    public Mono<TradeEvent> apply(TradeEvent event) {
        return validateTradeEvent(event)
                .flatMap(valid -> valid ? Mono.just(event) : Mono.empty());
    }

    /**
     * Validate trade event business rules.
     *
     * @param event Trade event
     * @return Mono containing true if valid, false if invalid
     */
    private Mono<Boolean> validateTradeEvent(TradeEvent event) {
        // Validate required fields are present
        if (event.getEventId() == null || event.getEventId().isBlank()) {
            log.warn("Invalid trade event: missing eventId");
            return Mono.just(false);
        }

        if (event.getOrderId() == null || event.getOrderId().isBlank()) {
            log.warn("Invalid trade event: missing orderId for event {}", event.getEventId());
            return Mono.just(false);
        }

        if (event.getSymbol() == null || event.getSymbol().isBlank()) {
            log.warn("Invalid trade event: missing symbol for event {}", event.getEventId());
            return Mono.just(false);
        }

        // Validate quantity and price are positive
        if (event.getQty() == null || event.getQty().compareTo(BigDecimal.ZERO) <= 0) {
            log.warn("Invalid trade event: invalid quantity for event {}", event.getEventId());
            return Mono.just(false);
        }

        if (event.getPrice() == null || event.getPrice().compareTo(BigDecimal.ZERO) <= 0) {
            log.warn("Invalid trade event: invalid price for event {}", event.getEventId());
            return Mono.just(false);
        }

        return Mono.just(true);
    }
}
