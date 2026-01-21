package com.example.sseconsumerdemo.core.pipeline;

import com.example.sseconsumerdemo.core.domain.event.AccountStatusEvent;
import com.example.sseconsumerdemo.core.domain.port.filter.FilterChain;
import com.example.sseconsumerdemo.core.domain.port.sink.EventSink;
import com.example.sseconsumerdemo.core.domain.port.source.EventSource;
import com.example.sseconsumerdemo.infrastructure.config.ReactiveErrorHandler;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

/**
 * Pipeline for processing account status events.
 * Orchestrates the flow: Source → FilterChain → Sink
 * Clean architecture: depends ONLY on abstractions (EventSource, FilterChain, EventSink)
 */
@Slf4j
@Component
public class AccountStatusPipeline {

    private final EventSource<AccountStatusEvent> accountStatusSource;
    private final FilterChain<AccountStatusEvent> accountStatusFilterChain;
    private final EventSink<AccountStatusEvent> eventSink;
    private final ReactiveErrorHandler errorHandler;

    /**
     * Constructor with dependency injection.
     * @Qualifier needed for eventSink to specify which EventSink bean to inject.
     */
    public AccountStatusPipeline(
            EventSource<AccountStatusEvent> accountStatusSource,
            FilterChain<AccountStatusEvent> accountStatusFilterChain,
            @Qualifier("accountStatusEventSink") EventSink<AccountStatusEvent> eventSink,
            ReactiveErrorHandler errorHandler) {
        this.accountStatusSource = accountStatusSource;
        this.accountStatusFilterChain = accountStatusFilterChain;
        this.eventSink = eventSink;
        this.errorHandler = errorHandler;
    }

    /**
     * Start the account status event processing pipeline.
     * Connects source → filters → sink in a reactive stream.
     */
    public void start() {
        log.info("Starting account status pipeline");

        accountStatusFilterChain.applyToFlux(accountStatusSource.stream())
                .doOnNext(event -> log.debug("Event passed through filter chain: {}", event))
                .flatMap(eventSink::publish)
                .doOnNext(v -> log.debug("Event published successfully"))
                .doOnError(errorHandler.handlePipelineError("account status"))
                .doOnSubscribe(s -> log.info("Account status pipeline subscribed to event stream"))
                .subscribe();

        log.info("Account status pipeline started successfully");
    }
}
