package com.example.sseconsumerdemo.infrastructure.sink;

import com.example.sseconsumerdemo.core.domain.event.StreamType;
import com.example.sseconsumerdemo.core.domain.event.TradeEvent;
import com.example.sseconsumerdemo.core.domain.port.sink.EventSink;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Event sink implementation for trade events.
 * Wraps EventPublisher with pre-configured stream type.
 */
@Component
@Qualifier("tradeEventSink")
@RequiredArgsConstructor
public class TradeEventSink implements EventSink<TradeEvent> {

    private final EventPublisher<TradeEvent> eventPublisher;

    @Override
    public Mono<Void> publish(TradeEvent event) {
        return eventPublisher.publish(event, StreamType.TRADES);
    }
}
