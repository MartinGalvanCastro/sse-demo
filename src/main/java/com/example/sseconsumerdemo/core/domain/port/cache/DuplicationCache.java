package com.example.sseconsumerdemo.core.domain.port.cache;

import reactor.core.publisher.Mono;

/**
 * Reactive cache interface for event deduplication.
 * Provides atomic check-and-mark operation for duplicate detection.
 * TTL is configured in the cache implementation (infrastructure concern).
 */
public interface DuplicationCache {

    /**
     * Atomically check if an event ID exists and mark it as seen.
     * Uses atomic operation (e.g., Redis SET NX).
     * TTL is handled by the implementation.
     *
     * @param eventId The event ID (ULID) to check and mark
     * @return Mono containing true if event is new (was marked), false if duplicate (already exists)
     */
    Mono<Boolean> checkAndMark(String eventId);
}
