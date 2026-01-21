package com.example.sseconsumerdemo.infrastructure.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.function.Consumer;

/**
 * Centralized error handling configuration for reactive streams.
 * Provides standardized logging and error handling patterns.
 */
@Slf4j
@Component
public class ReactiveErrorHandler {

    /**
     * Create error handler for infrastructure operations.
     * Logs errors with operation context and error details.
     *
     * @param operation The operation being performed (e.g., "SNS publish", "Redis cache")
     * @return Consumer for use with doOnError operator
     */
    public Consumer<Throwable> handleInfrastructureError(String operation) {
        return error -> log.error("Infrastructure error during {}: {} - {}",
                operation,
                error.getClass().getSimpleName(),
                error.getMessage(),
                error);
    }

    /**
     * Create error handler for infrastructure operations with context.
     * Logs errors with operation context, additional context, and error details.
     *
     * @param operation The operation being performed
     * @param context Additional context (e.g., "eventId=123", "streamType=TRADES")
     * @return Consumer for use with doOnError operator
     */
    public Consumer<Throwable> handleInfrastructureError(String operation, String context) {
        return error -> log.error("Infrastructure error during {} [{}]: {} - {}",
                operation,
                context,
                error.getClass().getSimpleName(),
                error.getMessage(),
                error);
    }

    /**
     * Create error handler for serialization errors.
     * Logs errors specific to JSON serialization/deserialization.
     *
     * @param operation The serialization operation
     * @return Consumer for use with doOnError operator
     */
    public Consumer<Throwable> handleSerializationError(String operation) {
        return error -> log.error("Serialization error during {}: {}",
                operation,
                error.getMessage(),
                error);
    }

    /**
     * Create error handler for pipeline operations.
     * Logs errors that occur in the reactive pipeline.
     *
     * @param pipelineStage The pipeline stage (e.g., "deduplication", "validation")
     * @return Consumer for use with doOnError operator
     */
    public Consumer<Throwable> handlePipelineError(String pipelineStage) {
        return error -> log.error("Pipeline error at {} stage: {} - {}",
                pipelineStage,
                error.getClass().getSimpleName(),
                error.getMessage(),
                error);
    }

    /**
     * Create error handler for stream state operations.
     * Logs errors related to stream state management.
     *
     * @param operation The state operation (e.g., "update", "retrieve")
     * @return Consumer for use with doOnError operator
     */
    public Consumer<Throwable> handleStateError(String operation) {
        return error -> log.error("Stream state error during {}: {}",
                operation,
                error.getMessage(),
                error);
    }
}
