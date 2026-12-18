package com.leogao.claimflow.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.leogao.claimflow.analytics.AnalyticsService;
import com.leogao.claimflow.analytics.AnalyticsSummary;
import com.leogao.claimflow.analytics.MonthlyTrend;
import com.leogao.claimflow.analytics.ProviderRanking;
import org.springframework.boot.autoconfigure.cache.RedisCacheManagerBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;

import java.time.Duration;

/**
 * One typed JSON serializer per cache: values stay human-readable in Redis and no
 * class names are embedded in the payload (unlike default Java serialization).
 */
@Configuration(proxyBeanMethods = false)
public class CacheConfig {

    @Bean
    RedisCacheManagerBuilderCustomizer analyticsCaches(ObjectMapper mapper, ClaimFlowProperties props) {
        Duration ttl = props.cache().analyticsTtl();
        return builder -> builder
                .withCacheConfiguration(AnalyticsService.SUMMARY_CACHE, json(mapper, AnalyticsSummary.class, ttl))
                .withCacheConfiguration(AnalyticsService.PROVIDERS_CACHE, json(mapper, ProviderRanking.class, ttl))
                .withCacheConfiguration(AnalyticsService.MONTHLY_CACHE, json(mapper, MonthlyTrend.class, ttl));
    }

    private static <T> RedisCacheConfiguration json(ObjectMapper mapper, Class<T> type, Duration ttl) {
        return RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(ttl)
                .disableCachingNullValues()
                .prefixCacheNameWith("claimflow:")
                .serializeValuesWith(RedisSerializationContext.SerializationPair.fromSerializer(
                        new Jackson2JsonRedisSerializer<>(mapper, type)));
    }
}
