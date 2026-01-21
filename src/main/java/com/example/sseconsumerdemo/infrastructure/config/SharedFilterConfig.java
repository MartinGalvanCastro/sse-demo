package com.example.sseconsumerdemo.infrastructure.config;

import com.example.sseconsumerdemo.core.domain.event.AccountStatusEvent;
import com.example.sseconsumerdemo.core.domain.event.TradeEvent;
import com.example.sseconsumerdemo.core.domain.port.cache.DuplicationCache;
import com.example.sseconsumerdemo.core.domain.port.filter.EventFilter;
import com.example.sseconsumerdemo.core.filter.shared.DeduplicationFilter;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configuration for shared filters used across multiple pipelines.
 * Provides deduplication filter beans for each event type.
 * Returns EventFilter interface (not concrete implementation) for proper DI.
 * TTL is configured in cache layer (RedisDuplicationCache), not here.
 */
@Configuration
@RequiredArgsConstructor
public class SharedFilterConfig {

    private final DuplicationCache duplicationCache;

    /**
     * Create deduplication filter for account status events.
     * Shared component - same deduplication logic for all account status streams.
     *
     * @return Deduplication filter bean (as EventFilter interface)
     */
    @Bean("accountStatusDeduplicationFilter")
    public EventFilter<AccountStatusEvent> accountStatusDeduplicationFilter() {
        return new DeduplicationFilter<>(duplicationCache);
    }

    /**
     * Create deduplication filter for trade events.
     * Shared component - same deduplication logic for all trade streams.
     *
     * @return Deduplication filter bean (as EventFilter interface)
     */
    @Bean("tradeDeduplicationFilter")
    public EventFilter<TradeEvent> tradeDeduplicationFilter() {
        return new DeduplicationFilter<>(duplicationCache);
    }
}
