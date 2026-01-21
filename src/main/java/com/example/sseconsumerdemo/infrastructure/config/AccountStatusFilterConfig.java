package com.example.sseconsumerdemo.infrastructure.config;

import com.example.sseconsumerdemo.core.domain.event.AccountStatusEvent;
import com.example.sseconsumerdemo.core.domain.port.filter.EventFilter;
import com.example.sseconsumerdemo.core.filter.pipeline.accountstatus.AccountStatusValidationFilter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configuration for account status pipeline-specific filters.
 * Provides validation filter beans for account status events.
 * Returns EventFilter interface (not concrete implementation) for proper DI.
 *
 * NOTE: We could mark AccountStatusValidationFilter with @Component instead,
 * but keeping @Bean here for consistency with other filter configurations
 * and explicit visibility of what filters are being created.
 */
@Configuration
public class AccountStatusFilterConfig {

    /**
     * Create validation filter for account status events.
     * Pipeline-specific component with account status business rules.
     * No dependencies needed - stateless validation logic.
     *
     * @return Validation filter bean (as EventFilter interface)
     */
    @Bean
    public EventFilter<AccountStatusEvent> accountStatusValidationFilter() {
        return new AccountStatusValidationFilter();
    }
}
