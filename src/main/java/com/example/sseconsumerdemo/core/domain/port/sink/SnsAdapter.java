package com.example.sseconsumerdemo.core.domain.port.sink;

import reactor.core.publisher.Mono;

/**
 * Adapter interface for SNS operations.
 * Abstracts AWS SNS client details from domain logic.
 *
 * @param <T> Event type to publish
 */
public interface SnsAdapter<T> {

    /**
     * Publish an event to SNS topic.
     * Handles serialization and SNS-specific operations.
     *
     * @param event The event to publish
     * @return Mono that completes when event is published
     */
    Mono<Void> publish(T event);
}
