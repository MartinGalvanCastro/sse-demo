package com.example.sseconsumerdemo.core.filter.shared;

import com.example.sseconsumerdemo.core.domain.port.cache.DuplicationCache;
import com.example.sseconsumerdemo.core.domain.port.filter.EventFilter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

/**
 * Filter for event deduplication using cache.
 * Filters out duplicate events based on event ID.
 * Generic implementation - works with any event type that has an eventId field.
 * TTL is handled by the cache implementation (infrastructure concern).
 *
 * @param <T> Event type that has an eventId field
 */
@Slf4j
@RequiredArgsConstructor
public class DeduplicationFilter<T> implements EventFilter<T> {

    private final DuplicationCache duplicationCache;

    /**
     * Apply deduplication logic to an event.
     * Returns the event if it's new, or empty Mono if it's a duplicate.
     *
     * @param event The event to filter
     * @return Mono containing the event if new, or empty if duplicate
     */
    @Override
    public Mono<T> apply(T event) {
        String eventId = extractEventId(event);

        return duplicationCache.checkAndMark(eventId)
                .flatMap(isNew -> {
                    if (isNew) {
                        return Mono.just(event);
                    } else {
                        log.info("Filtered duplicate event: {}", eventId);
                        return Mono.empty();
                    }
                })
                .doOnError(error -> log.error("Error in deduplication filter for event {}: {}",
                        eventId, error.getMessage()));
    }

    /**
     * Extract event ID from event object using reflection.
     * Assumes all events have a getEventId() method.
     *
     * @param event The event object
     * @return Event ID string
     */
    private String extractEventId(T event) {
        try {
            return (String) event.getClass().getMethod("getEventId").invoke(event);
        } catch (Exception e) {
            throw new IllegalArgumentException("Event must have getEventId() method", e);
        }
    }
}
