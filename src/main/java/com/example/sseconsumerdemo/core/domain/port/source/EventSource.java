package com.example.sseconsumerdemo.core.domain.port.source;

import reactor.core.publisher.Flux;

/**
 * Source adapter interface for event streams.
 * Implementations fetch events from external systems and emit them as a reactive stream.
 *
 * @param <T> The event type to emit
 */
public interface EventSource<T> {

    /**
     * Get the event stream.
     * Returns a Flux of events that can be consumed reactively.
     *
     * @return Flux of events
     */
    Flux<T> stream();
}
