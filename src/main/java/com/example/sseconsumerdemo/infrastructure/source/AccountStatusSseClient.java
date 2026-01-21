package com.example.sseconsumerdemo.infrastructure.source;

import com.example.sseconsumerdemo.core.domain.port.source.EventSource;
import com.example.sseconsumerdemo.core.domain.port.cache.StreamState;
import com.example.sseconsumerdemo.core.domain.event.AccountStatusEvent;
import com.example.sseconsumerdemo.core.domain.event.StreamType;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

/**
 * SSE client for account status events.
 * Connects to the /v1/events/accounts/status endpoint and streams events.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AccountStatusSseClient implements EventSource<AccountStatusEvent> {

    private static final String ENDPOINT = "/v1/events/accounts/status";

    private final WebClient sseWebClient;
    private final StreamState streamState;
    private final ObjectMapper objectMapper;

    /**
     * Get the account status event stream.
     * Supports reconnection via StreamState and since_ulid parameter.
     *
     * @return Flux of account status events
     */
    @Override
    public Flux<AccountStatusEvent> stream() {
        return streamState.getLastProcessedEventId(StreamType.ACCOUNT_STATUS)
                .defaultIfEmpty("")
                .flatMapMany(lastEventId -> {
                    log.info("Starting account status stream. Last event ID: {}",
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
                            .doOnSubscribe(s -> log.debug("Subscribed to account status SSE stream"))
                            .doOnNext(sse -> log.debug("Received raw SSE event - id: {}, event: {}, data length: {}",
                                    sse.id(), sse.event(), sse.data() != null ? sse.data().length() : 0))
                            .mapNotNull(this::parseEvent)
                            .doOnNext(event -> log.debug("Parsed account status event: {}", event.getEventId()))
                            .doOnError(error -> log.error("Error in account status stream: {}", error.getMessage(), error))
                            .doOnComplete(() -> log.warn("Account status SSE stream completed"))
                            .retry();
                });
    }

    /**
     * Parse SSE event to domain event.
     *
     * @param sse Server-Sent Event
     * @return Parsed AccountStatusEvent or null if parsing fails
     */
    private AccountStatusEvent parseEvent(ServerSentEvent<String> sse) {
        try {
            String data = sse.data();
            if (data == null) {
                log.warn("Received SSE with null data");
                return null;
            }

            return objectMapper.readValue(data, AccountStatusEvent.class);
        } catch (Exception e) {
            log.error("Error parsing account status event: {}", e.getMessage());
            return null;
        }
    }
}
