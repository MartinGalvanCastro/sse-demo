package com.example.sseconsumerdemo.infrastructure.cache;

import com.example.sseconsumerdemo.core.domain.port.cache.StreamState;
import com.example.sseconsumerdemo.core.domain.event.StreamType;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Redis implementation of StreamState.
 * Stores last processed event ID and timestamp for each stream type.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisStreamState implements StreamState {

    private static final String KEY_PREFIX = "stream:state:";

    private final ReactiveRedisTemplate<String, String> redisTemplate;
    private final ObjectMapper objectMapper;

    /**
     * Get the last processed event ID for a stream type.
     *
     * @param streamType The stream type
     * @return Mono containing the last event ID (ULID), or empty if no state exists
     */
    @Override
    public Mono<String> getLastProcessedEventId(StreamType streamType) {
        String key = KEY_PREFIX + streamType.name();

        return redisTemplate.opsForValue()
                .get(key)
                .flatMap(json -> {
                    try {
                        Map<String, String> state = objectMapper.readValue(
                                json,
                                objectMapper.getTypeFactory().constructMapType(HashMap.class, String.class, String.class)
                        );
                        String eventId = state.get("eventId");
                        log.debug("Retrieved last event ID for {}: {}", streamType, eventId);
                        return Mono.justOrEmpty(eventId);
                    } catch (JsonProcessingException e) {
                        log.error("Error parsing stream state for {}: {}", streamType, e.getMessage());
                        return Mono.empty();
                    }
                })
                .doOnError(error -> log.error("Error retrieving stream state for {}: {}", streamType, error.getMessage()));
    }

    /**
     * Update the last processed event ID for a stream type.
     *
     * @param streamType The stream type
     * @param eventId    The event ID (ULID)
     * @param timestamp  The event timestamp
     * @return Mono that completes when state is updated
     */
    @Override
    public Mono<Void> updateLastProcessedEvent(StreamType streamType, String eventId, Instant timestamp) {
        String key = KEY_PREFIX + streamType.name();

        Map<String, String> state = new HashMap<>();
        state.put("eventId", eventId);
        state.put("timestamp", timestamp.toString());

        try {
            String json = objectMapper.writeValueAsString(state);

            return redisTemplate.opsForValue()
                    .set(key, json)
                    .doOnSuccess(result -> log.debug("Updated stream state for {}: eventId={}, timestamp={}",
                            streamType, eventId, timestamp))
                    .doOnError(error -> log.error("Error updating stream state for {}: {}", streamType, error.getMessage()))
                    .then();
        } catch (JsonProcessingException e) {
            log.error("Error serializing stream state for {}: {}", streamType, e.getMessage());
            return Mono.error(e);
        }
    }
}
