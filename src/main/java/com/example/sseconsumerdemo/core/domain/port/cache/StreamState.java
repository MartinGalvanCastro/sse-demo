package com.example.sseconsumerdemo.core.domain.port.cache;

import com.example.sseconsumerdemo.core.domain.event.StreamType;
import reactor.core.publisher.Mono;

import java.time.Instant;

/**
 * Reactive interface for managing stream state.
 * Tracks last processed event ID for reconnection support.
 */
public interface StreamState {

    /**
     * Get the last processed event ID for a stream type.
     * Used for reconnection to resume from the last processed event.
     *
     * @param streamType The stream type
     * @return Mono containing the last event ID (ULID), or empty if no state exists
     */
    Mono<String> getLastProcessedEventId(StreamType streamType);

    /**
     * Update the last processed event ID for a stream type.
     * Should be called after successfully processing each event.
     *
     * @param streamType The stream type
     * @param eventId    The event ID (ULID)
     * @param timestamp  The event timestamp
     * @return Mono that completes when state is updated
     */
    Mono<Void> updateLastProcessedEvent(StreamType streamType, String eventId, Instant timestamp);
}
