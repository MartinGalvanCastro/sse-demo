package com.example.sseconsumerdemo.infrastructure.config;

import com.example.sseconsumerdemo.core.domain.event.TradeEvent;
import com.example.sseconsumerdemo.core.domain.port.filter.EventFilter;
import com.example.sseconsumerdemo.core.filter.pipeline.trade.TradeValidationFilter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configuration for trade pipeline-specific filters.
 * Provides validation filter beans for trade events.
 * Returns EventFilter interface (not concrete implementation) for proper DI.
 *
 * NOTE: We could mark TradeValidationFilter with @Component instead,
 * but keeping @Bean here for consistency with other filter configurations
 * and explicit visibility of what filters are being created.
 */
@Configuration
public class TradeFilterConfig {

    /**
     * Create validation filter for trade events.
     * Pipeline-specific component with trade business rules.
     * No dependencies needed - stateless validation logic.
     *
     * @return Validation filter bean (as EventFilter interface)
     */
    @Bean
    public EventFilter<TradeEvent> tradeValidationFilter() {
        return new TradeValidationFilter();
    }
}
