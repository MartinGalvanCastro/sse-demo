package com.example.sseconsumerdemo.adapter.lifecycle;

import com.example.sseconsumerdemo.core.pipeline.AccountStatusPipeline;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.stereotype.Component;

/**
 * Lifecycle hook for account status stream.
 * Starts the account status pipeline when application is ready.
 * Separate lifecycle per stream for independent management.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       AccountStatusStreamLifecycle implements ApplicationListener<ApplicationReadyEvent> {

    private final AccountStatusPipeline accountStatusPipeline;

    @Override
    public void onApplicationEvent(ApplicationReadyEvent event) {
        log.info("Starting account status stream pipeline");
        accountStatusPipeline.start();  // Non-blocking - runs on event loop
    }
}
