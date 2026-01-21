package com.example.sseconsumerdemo.infrastructure.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;

/**
 * Configuration for WebClient used to connect to SSE endpoints.
 */
@Configuration
public class WebClientConfig {

    @Value("${sse.base-url}")
    private String sseBaseUrl;

    /**
     * Create a WebClient configured for SSE streaming.
     * Configured with connection pooling and timeouts appropriate for long-lived connections.
     *
     * @return Configured WebClient instance
     */
    @Bean
    public WebClient sseWebClient() {
        // Configure HttpClient with appropriate timeouts for SSE
        HttpClient httpClient = HttpClient.create()
                .responseTimeout(Duration.ZERO)  // No timeout for SSE streams
                .keepAlive(true);

        return WebClient.builder()
                .baseUrl(sseBaseUrl)
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
    }
}
