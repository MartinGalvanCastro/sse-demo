package com.example.sseconsumerdemo.infrastructure.sink.aws;

import com.example.sseconsumerdemo.core.domain.port.sink.SnsAdapter;
import com.example.sseconsumerdemo.infrastructure.config.ReactiveErrorHandler;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import software.amazon.awssdk.services.sns.SnsAsyncClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;

/**
 * AWS SNS implementation of SnsAdapter.
 * Handles AWS-specific SNS client operations, serialization, and configuration.
 *
 * @param <T> Event type to publish
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AwsSnsAdapter<T> implements SnsAdapter<T> {

    @Value("${aws.sns.topic-arn}")
    private String topicArn;

    private final SnsAsyncClient snsAsyncClient;
    private final ObjectMapper objectMapper;
    private final ReactiveErrorHandler errorHandler;

    /**
     * Publish an event to AWS SNS topic.
     * Serializes event to JSON and publishes to SNS.
     * Fully non-blocking using SnsAsyncClient.
     *
     * @param event The event to publish
     * @return Mono that completes when the event is published
     */
    @Override
    public Mono<Void> publish(T event) {
        try {
            String message = objectMapper.writeValueAsString(event);
            String eventId = extractEventId(event);

            PublishRequest request = PublishRequest.builder()
                    .topicArn(topicArn)
                    .message(message)
                    .build();

            return Mono.fromFuture(snsAsyncClient.publish(request))
                    .doOnSuccess(response -> log.debug("Published event to SNS: messageId={}, eventId={}",
                            response.messageId(), eventId))
                    .doOnError(errorHandler.handleInfrastructureError("SNS publish", "eventId=" + eventId))
                    .then();
        } catch (JsonProcessingException e) {
            String eventId = extractEventId(event);
            log.error("JSON serialization failed for event: eventId={}", eventId, e);
            return Mono.error(new RuntimeException("Error serializing event: eventId=" + eventId, e));
        }
    }

    /**
     * Extract event ID from event object using reflection.
     * Best-effort extraction for logging purposes.
     *
     * @param event The event object
     * @return Event ID string or "unknown" if extraction fails
     */
    private String extractEventId(T event) {
        try {
            return (String) event.getClass().getMethod("getEventId").invoke(event);
        } catch (Exception e) {
            return "unknown";
        }
    }
}
