package com.example.sseconsumerdemo.infrastructure.cache;

import com.example.sseconsumerdemo.core.domain.port.cache.DuplicationCache;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * Redis implementation of DuplicationCache.
 * Uses Redis SET NX (set if not exists) for atomic check-and-mark operation.
 * TTL is configured via application.yml - this is infrastructure/cache concern.
 */
@Slf4j
@Component
public class RedisDuplicationCache implements DuplicationCache {

    private static final String KEY_PREFIX = "event:";

    private final ReactiveRedisTemplate<String, String> redisTemplate;
    private final Duration ttl;

    public RedisDuplicationCache(
            ReactiveRedisTemplate<String, String> redisTemplate,
            @Value("${cache.deduplication.ttl-hours}") long ttlHours) {
        this.redisTemplate = redisTemplate;
        this.ttl = Duration.ofHours(ttlHours);
    }

    /**
     * Atomically check if an event ID exists and mark it as seen.
     * Uses Redis SET NX for atomic operation with configured TTL.
     *
     * @param eventId The event ID (ULID) to check and mark
     * @return Mono containing true if event is new (was marked), false if duplicate (already exists)
     */
    @Override
    public Mono<Boolean> checkAndMark(String eventId) {
        String key = KEY_PREFIX + eventId;

        return redisTemplate.opsForValue()
                .setIfAbsent(key, "1", ttl)
                .defaultIfEmpty(false)
                .doOnNext(isNew -> {
                    if (isNew) {
                        log.debug("Event marked as new: {}", eventId);
                    } else {
                        log.debug("Duplicate event detected: {}", eventId);
                    }
                })
                .doOnError(error -> log.error("Error checking/marking event {}: {}", eventId, error.getMessage()));
    }
}
