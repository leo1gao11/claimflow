package com.leogao.claimflow.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.math.BigDecimal;
import java.time.Duration;

@ConfigurationProperties(prefix = "claimflow")
public record ClaimFlowProperties(Kafka kafka, Sweeper sweeper, Adjudication adjudication, Cache cache) {

    public record Kafka(String topic, String dltTopic, int partitions, Retry retry) {
    }

    public record Retry(int maxRetries, Duration initialInterval, double multiplier, Duration maxInterval) {
    }

    /** Re-publishes claims whose event was lost (e.g. the broker was down when the claim was saved). */
    public record Sweeper(boolean enabled, Duration interval, Duration staleAfter, int maxPublishAttempts, int batchSize) {
    }

    public record Adjudication(BigDecimal coinsuranceRate, int timelyFilingDays) {
    }

    public record Cache(Duration analyticsTtl) {
    }
}
