package com.example.sseconsumerdemo.infrastructure.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sns.SnsAsyncClient;

import java.net.URI;

/**
 * Configuration for AWS services (LocalStack).
 */
@Configuration
public class AwsConfig {

    @Value("${aws.sns.endpoint}")
    private String snsEndpoint;

    @Value("${aws.region}")
    private String region;

    /**
     * Create SNS async client configured for LocalStack.
     * Fully non-blocking client for reactive pipelines.
     * Uses dummy credentials for LocalStack compatibility.
     *
     * @return Configured SNS async client
     */
    @Bean
    public SnsAsyncClient snsAsyncClient() {
        return SnsAsyncClient.builder()
                .endpointOverride(URI.create(snsEndpoint))
                .region(Region.of(region))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test", "test")))
                .build();
    }
}
