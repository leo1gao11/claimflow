package com.leogao.claimflow.analytics;

import java.math.BigDecimal;
import java.util.List;

public record MonthlyTrend(int year, List<Month> months) {

    public record Month(int month, long claims, long processed, BigDecimal paidTotal) {
    }
}
