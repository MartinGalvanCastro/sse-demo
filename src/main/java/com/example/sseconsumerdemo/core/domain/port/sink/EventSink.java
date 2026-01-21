package com.example.sseconsumerdemo.core.domain.port.sink;

import reactor.core.publisher.Mono;

/**
 * Sink adapter interface for event publishing.
 * Implementations publish events to external systems.
 *
 * @param <T> The event type to publish
 */
public interface EventSink<T> {

    /**
     * Publish an event to the sink.
     *
     * @param event The event to publish
     * @return Mono that completes when the event is published
     */
    Mono<Void> publish(T event);
}
