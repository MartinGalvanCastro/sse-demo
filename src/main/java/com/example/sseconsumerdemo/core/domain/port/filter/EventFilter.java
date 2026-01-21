package com.example.sseconsumerdemo.core.domain.port.filter;

import reactor.core.publisher.Mono;

/**
 * Event filter interface for event processing pipeline.
 * All filters implement this single interface with a single apply method.
 * Renamed from ReactiveFilter for better semantic meaning in Pipe & Filter architecture.
 *
 * @param <T> The event type to filter
 */
public interface EventFilter<T> {

    /**
     * Apply filter logic to an event.
     * Returns the event if it passes the filter, or empty Mono if filtered out.
     *
     * @param event The event to filter
     * @return Mono containing the event if it passes, or empty if filtered out
     */
    Mono<T> apply(T event);
}
