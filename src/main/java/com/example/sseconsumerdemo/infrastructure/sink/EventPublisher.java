package com.example.sseconsumerdemo.infrastructure.sink;

import com.example.sseconsumerdemo.core.domain.port.sink.EventSink;
import com.example.sseconsumerdemo.core.domain.port.sink.SnsAdapter;
import com.example.sseconsumerdemo.core.domain.port.cache.StreamState;
import com.example.sseconsumerdemo.core.domain.event.StreamType;
import com.example.sseconsumerdemo.infrastructure.config.ReactiveErrorHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Instant;

/**
 * Event publisher that completes event processing.
 * Publishes events to SNS and updates stream state for reconnection tracking.
 * This is the terminal sink that ends the reactive stream.
 *
 * @param <T> Event type to publish
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class EventPublisher<T> implements EventSink<T> {

    private final SnsAdapter<T> snsAdapter;
    private final StreamState streamState;
    private final ReactiveErrorHandler errorHandler;

    /**
     * Publish event and update stream state.
     * Delegates to SNS adapter for publishing, then updates stream state.
     *
     * @param event The event to publish
     * @param streamType The stream type for state tracking
     * @return Mono that completes when both operations succeed
     */
    public Mono<Void> publish(T event, StreamType streamType) {
        String eventId = extractEventId(event);
        Instant timestamp = extractTimestamp(event);
        String context = String.format("streamType=%s, eventId=%s", streamType, eventId);

        return snsAdapter.publish(event)
                .then(streamState.updateLastProcessedEvent(streamType, eventId, timestamp))
                .doOnSuccess(v -> log.debug("Successfully published and tracked event: {}", context))
                .doOnError(errorHandler.handleInfrastructureError("event publish and track", context));
    }

    @Override
    public Mono<Void> publish(T event) {
        throw new UnsupportedOperationException(
                "Use publish(event, streamType) instead - stream type is required for state tracking");
    }

    /**
     * Extract event ID from event object using reflection.
     *
     * @param event The event object
     * @return Event ID string
     */
    private String extractEventId(T event) {
        try {
            return (String) event.getClass().getMethod("getEventId").invoke(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to extract eventId from event", e);
        }
    }

    /**
     * Extract timestamp from event object using reflection.
     *
     * @param event The event object
     * @return Event timestamp
     */
    private Instant extractTimestamp(T event) {
        try {
            return (Instant) event.getClass().getMethod("getTimestamp").invoke(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to extract timestamp from event", e);
        }
    }
}
