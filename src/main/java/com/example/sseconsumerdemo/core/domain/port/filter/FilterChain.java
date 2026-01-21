package com.example.sseconsumerdemo.core.domain.port.filter;

import jakarta.annotation.Nonnull;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.List;

/**
 * FilterChain implementation using the Chain of Responsibility pattern.
 * Provides type-safe composition of EventFilters for dependency injection.
 * Allows flexible ordering and composition of filters in processing pipelines.
 * Final class - not intended for extension.
 *
 * @param <T> The event type to filter
 */
public final class FilterChain<T> {

    private final List<EventFilter<T>> filters;

    /**
     * Private constructor - use builder to create instances.
     *
     * @param filters List of filters to apply in order
     */
    private FilterChain(List<EventFilter<T>> filters) {
        this.filters = new ArrayList<>(filters);
    }

    /**
     * Apply all filters in the chain to a Flux stream.
     * Filters are applied sequentially using flatMap composition.
     *
     * @param source Source Flux to filter
     * @return Filtered Flux after applying all filters
     */
    @Nonnull
    public Flux<T> applyToFlux(@Nonnull Flux<T> source) {
        Flux<T> flux = source;
        for (EventFilter<T> filter : filters) {
            flux = flux.flatMap(filter::apply);
        }
        return flux;
    }

    /**
     * Get the number of filters in this chain.
     *
     * @return Filter count
     */
    public int size() {
        return filters.size();
    }

    /**
     * Create a new FilterChain builder.
     *
     * @param <T> The event type
     * @return New builder instance
     */
    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    /**
     * Builder for constructing FilterChain instances.
     *
     * @param <T> The event type
     */
    public static class Builder<T> {
        private final List<EventFilter<T>> filters = new ArrayList<>();

        /**
         * Add a filter to the chain.
         * Filters will be applied in the order they are added.
         *
         * @param filter Filter to add
         * @return This builder for method chaining
         */
        @Nonnull
        public Builder<T> addFilter(@Nonnull EventFilter<T> filter) {
            filters.add(filter);
            return this;
        }

        /**
         * Build the FilterChain instance.
         *
         * @return New FilterChain with all added filters
         */
        @Nonnull
        public FilterChain<T> build() {
            if (filters.isEmpty()) {
                throw new IllegalStateException("FilterChain must have at least one filter");
            }
            return new FilterChain<>(filters);
        }
    }
}
