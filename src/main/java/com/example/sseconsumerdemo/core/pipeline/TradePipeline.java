package com.example.sseconsumerdemo.core.pipeline;

import com.example.sseconsumerdemo.core.domain.event.TradeEvent;
import com.example.sseconsumerdemo.core.domain.port.filter.FilterChain;
import com.example.sseconsumerdemo.core.domain.port.sink.EventSink;
import com.example.sseconsumerdemo.core.domain.port.source.EventSource;
import com.example.sseconsumerdemo.infrastructure.config.ReactiveErrorHandler;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

/**
 * Pipeline for processing trade events.
 * Orchestrates the flow: Source → FilterChain → Sink
 * Clean architecture: depends ONLY on abstractions (EventSource, FilterChain, EventSink)
 */
@Slf4j
@Component
public class TradePipeline {

    private final EventSource<TradeEvent> tradeSource;
    private final FilterChain<TradeEvent> tradeFilterChain;
    private final EventSink<TradeEvent> eventSink;
    private final ReactiveErrorHandler errorHandler;

    /**
     * Constructor with dependency injection.
     * @Qualifier needed for eventSink to specify which EventSink bean to inject.
     */
    public TradePipeline(
            EventSource<TradeEvent> tradeSource,
            FilterChain<TradeEvent> tradeFilterChain,
            @Qualifier("tradeEventSink") EventSink<TradeEvent> eventSink,
            ReactiveErrorHandler errorHandler) {
        this.tradeSource = tradeSource;
        this.tradeFilterChain = tradeFilterChain;
        this.eventSink = eventSink;
        this.errorHandler = errorHandler;
    }

    /**
     * Start the trade event processing pipeline.
     * Connects source → filters → sink in a reactive stream.
     */
    public void start() {
        log.info("Starting trade pipeline");

        tradeFilterChain.applyToFlux(tradeSource.stream())
                .doOnNext(event -> log.debug("Event passed through filter chain: {}", event))
                .flatMap(eventSink::publish)
                .doOnNext(v -> log.debug("Event published successfully"))
                .doOnError(errorHandler.handlePipelineError("trade"))
                .doOnSubscribe(s -> log.info("Trade pipeline subscribed to event stream"))
                .subscribe();

        log.info("Trade pipeline started successfully");
    }
}
