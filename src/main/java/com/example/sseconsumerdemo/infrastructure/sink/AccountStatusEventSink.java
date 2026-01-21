package com.example.sseconsumerdemo.infrastructure.sink;

import com.example.sseconsumerdemo.core.domain.event.AccountStatusEvent;
import com.example.sseconsumerdemo.core.domain.event.StreamType;
import com.example.sseconsumerdemo.core.domain.port.sink.EventSink;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Event sink implementation for account status events.
 * Wraps EventPublisher with pre-configured stream type.
 */
@Component
@Qualifier("accountStatusEventSink")
@RequiredArgsConstructor
public class AccountStatusEventSink implements EventSink<AccountStatusEvent> {

    private final EventPublisher<AccountStatusEvent> eventPublisher;

    @Override
    public Mono<Void> publish(AccountStatusEvent event) {
        return eventPublisher.publish(event, StreamType.ACCOUNT_STATUS);
    }
}
