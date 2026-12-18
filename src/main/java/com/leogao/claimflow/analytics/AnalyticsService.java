package com.leogao.claimflow.analytics;

import org.springframework.cache.annotation.Cacheable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Aggregate queries over claims. Results are cached in Redis with a short TTL: dashboards
 * hit the same date ranges repeatedly, and a few minutes of staleness is acceptable for
 * statistics. Queries run against the covering index idx_claims_service_date.
 */
@Service
public class AnalyticsService {

    public static final String SUMMARY_CACHE = "analytics-summary";
    public static final String PROVIDERS_CACHE = "analytics-top-providers";
    public static final String MONTHLY_CACHE = "analytics-monthly";

    private final JdbcClient jdbc;

    public AnalyticsService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Cacheable(cacheNames = SUMMARY_CACHE, key = "#from + ':' + #to")
    public AnalyticsSummary summary(LocalDate from, LocalDate to) {
        return jdbc.sql("""
                        select count(*)                                                    as total,
                               count(*) filter (where status = 'RECEIVED')                 as received,
                               count(*) filter (where status = 'PROCESSED')                as processed,
                               count(*) filter (where status = 'REJECTED')                 as rejected,
                               count(*) filter (where status = 'FAILED')                   as failed,
                               coalesce(sum(billed_amount), 0)                             as billed,
                               coalesce(sum(allowed_amount) filter (where status = 'PROCESSED'), 0) as allowed,
                               coalesce(sum(paid_amount) filter (where status = 'PROCESSED'), 0)    as paid
                        from claims
                        where service_date between :from and :to
                        """)
                .param("from", from)
                .param("to", to)
                .query((rs, n) -> {
                    long processed = rs.getLong("processed");
                    long rejected = rs.getLong("rejected");
                    long decided = processed + rejected;
                    return new AnalyticsSummary(from, to, rs.getLong("total"), rs.getLong("received"),
                            processed, rejected, rs.getLong("failed"),
                            rs.getBigDecimal("billed"), rs.getBigDecimal("allowed"), rs.getBigDecimal("paid"),
                            decided == 0 ? 0.0 : (double) rejected / decided);
                })
                .single();
    }

    @Cacheable(cacheNames = PROVIDERS_CACHE, key = "#from + ':' + #to + ':' + #limit")
    public ProviderRanking topProviders(LocalDate from, LocalDate to, int limit) {
        List<ProviderStat> stats = jdbc.sql("""
                        select provider_id,
                               count(*)           as claims,
                               sum(billed_amount) as billed,
                               sum(paid_amount)   as paid
                        from claims
                        where service_date between :from and :to
                          and status = 'PROCESSED'
                        group by provider_id
                        order by paid desc, provider_id
                        limit :limit
                        """)
                .param("from", from)
                .param("to", to)
                .param("limit", limit)
                .query((rs, n) -> new ProviderStat(rs.getString("provider_id"), rs.getLong("claims"),
                        rs.getBigDecimal("billed"), rs.getBigDecimal("paid")))
                .list();
        return new ProviderRanking(from, to, limit, new ArrayList<>(stats));
    }

    @Cacheable(cacheNames = MONTHLY_CACHE, key = "#year")
    public MonthlyTrend monthly(int year) {
        Map<Integer, MonthlyTrend.Month> byMonth = jdbc.sql("""
                        select extract(month from service_date)::int                       as month,
                               count(*)                                                     as claims,
                               count(*) filter (where status = 'PROCESSED')                 as processed,
                               coalesce(sum(paid_amount) filter (where status = 'PROCESSED'), 0) as paid
                        from claims
                        where service_date >= :start and service_date < :end
                        group by 1
                        """)
                .param("start", LocalDate.of(year, 1, 1))
                .param("end", LocalDate.of(year + 1, 1, 1))
                .query((rs, n) -> new MonthlyTrend.Month(rs.getInt("month"), rs.getLong("claims"),
                        rs.getLong("processed"), rs.getBigDecimal("paid")))
                .list().stream()
                .collect(Collectors.toMap(MonthlyTrend.Month::month, Function.identity()));

        List<MonthlyTrend.Month> months = new ArrayList<>(12);
        for (int m = 1; m <= 12; m++) {
            months.add(byMonth.getOrDefault(m, new MonthlyTrend.Month(m, 0, 0, BigDecimal.ZERO)));
        }
        return new MonthlyTrend(year, months);
    }
}
