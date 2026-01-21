package com.example.sseconsumerdemo.adapter.lifecycle;

import com.example.sseconsumerdemo.core.pipeline.TradePipeline;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.stereotype.Component;

/**
 * Lifecycle hook for trade stream.
 * Starts the trade pipeline when application is ready.
 * Separate lifecycle per stream for independent management.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TradeStreamLifecycle implements ApplicationListener<ApplicationReadyEvent> {

    private final TradePipeline tradePipeline;

    @Override
    public void onApplicationEvent(ApplicationReadyEvent event) {
        log.info("Starting trade stream pipeline");
        tradePipeline.start();  // Non-blocking - runs on event loop
    }
}
