package com.example.sseconsumerdemo.infrastructure.source;

import com.example.sseconsumerdemo.core.domain.port.source.EventSource;
import com.example.sseconsumerdemo.core.domain.port.cache.StreamState;
import com.example.sseconsumerdemo.core.domain.event.StreamType;
import com.example.sseconsumerdemo.core.domain.event.TradeEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

/**
 * SSE client for trade events.
 * Connects to the /v2/events/trades endpoint and streams events.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TradeSseClient implements EventSource<TradeEvent> {

    private static final String ENDPOINT = "/v2/events/trades";

    private final WebClient sseWebClient;
    private final StreamState streamState;
    private final ObjectMapper objectMapper;

    /**
     * Get the trade event stream.
     * Supports reconnection via StreamState and since_ulid parameter.
     *
     * @return Flux of trade events
     */
    @Override
    public Flux<TradeEvent> stream() {
        return streamState.getLastProcessedEventId(StreamType.TRADES)
                .defaultIfEmpty("")
                .flatMapMany(lastEventId -> {
                    log.info("Starting trade stream. Last event ID: {}",
                            lastEventId.isEmpty() ? "none" : lastEventId);

                    return sseWebClient.get()
                            .uri(uriBuilder -> {
                                uriBuilder.path(ENDPOINT);
                                if (!lastEventId.isEmpty()) {
                                    uriBuilder.queryParam("since_ulid", lastEventId);
                                    log.info("Reconnecting with since_ulid={}", lastEventId);
                                }
                                return uriBuilder.build();
                            })
                            .retrieve()
                            .bodyToFlux(new ParameterizedTypeReference<ServerSentEvent<String>>() {})
                            .doOnSubscribe(s -> log.debug("Subscribed to trade SSE stream"))
                            .doOnNext(sse -> log.debug("Received raw SSE event - id: {}, event: {}, data length: {}",
                                    sse.id(), sse.event(), sse.data() != null ? sse.data().length() : 0))
                            .mapNotNull(this::parseEvent)
                            .doOnNext(event -> log.debug("Parsed trade event: {}", event.getEventId()))
                            .doOnError(error -> log.error("Error in trade stream: {}", error.getMessage(), error))
                            .doOnComplete(() -> log.warn("Trade SSE stream completed"))
                            .retry();
                });
    }

    /**
     * Parse SSE event to domain event.
     *
     * @param sse Server-Sent Event
     * @return Parsed TradeEvent or null if parsing fails
     */
    private TradeEvent parseEvent(ServerSentEvent<String> sse) {
        try {
            String data = sse.data();
            if (data == null) {
                log.warn("Received SSE with null data");
                return null;
            }

            return objectMapper.readValue(data, TradeEvent.class);
        } catch (Exception e) {
            log.error("Error parsing trade event: {}", e.getMessage());
            return null;
        }
    }
}
