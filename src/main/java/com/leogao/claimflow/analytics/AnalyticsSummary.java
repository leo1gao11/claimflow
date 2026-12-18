package com.leogao.claimflow.analytics;

import java.math.BigDecimal;
import java.time.LocalDate;

public record AnalyticsSummary(
        LocalDate from,
        LocalDate to,
        long totalClaims,
        long received,
        long processed,
        long rejected,
        long failed,
        BigDecimal billedTotal,
        BigDecimal allowedTotal,
        BigDecimal paidTotal,
        double rejectionRate
) {
}
