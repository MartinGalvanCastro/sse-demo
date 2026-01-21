package com.example.sseconsumerdemo.infrastructure.config;

import com.example.sseconsumerdemo.core.domain.event.AccountStatusEvent;
import com.example.sseconsumerdemo.core.domain.event.TradeEvent;
import com.example.sseconsumerdemo.core.domain.port.filter.EventFilter;
import com.example.sseconsumerdemo.core.domain.port.filter.FilterChain;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configuration for filter chains.
 * Assembles individual filters into complete processing chains for each pipeline.
 * Type-safe: each chain is typed to its specific event type.
 * Depends ONLY on EventFilter interface - not concrete implementations.
 */
@Configuration
public class FilterChainConfig {

    /**
     * Create filter chain for account status events.
     * Chain order: Deduplication → Validation
     *
     * @param dedupFilter Deduplication filter (as EventFilter interface)
     * @param validationFilter Validation filter (as EventFilter interface)
     * @return Complete filter chain for account status events
     */
    @Bean
    public FilterChain<AccountStatusEvent> accountStatusFilterChain(
            @Qualifier("accountStatusDeduplicationFilter") EventFilter<AccountStatusEvent> dedupFilter,
            @Qualifier("accountStatusValidationFilter") EventFilter<AccountStatusEvent> validationFilter) {

        return FilterChain.<AccountStatusEvent>builder()
                .addFilter(dedupFilter)
                .addFilter(validationFilter)
                .build();
    }

    /**
     * Create filter chain for trade events.
     * Chain order: Deduplication → Validation
     *
     * @param dedupFilter Deduplication filter (as EventFilter interface)
     * @param validationFilter Validation filter (as EventFilter interface)
     * @return Complete filter chain for trade events
     */
    @Bean
    public FilterChain<TradeEvent> tradeFilterChain(
            @Qualifier("tradeDeduplicationFilter") EventFilter<TradeEvent> dedupFilter,
            @Qualifier("tradeValidationFilter") EventFilter<TradeEvent> validationFilter) {

        return FilterChain.<TradeEvent>builder()
                .addFilter(dedupFilter)
                .addFilter(validationFilter)
                .build();
    }
}
