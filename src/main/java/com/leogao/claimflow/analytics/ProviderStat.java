package com.leogao.claimflow.analytics;

import java.math.BigDecimal;

public record ProviderStat(String providerId, long claims, BigDecimal billedTotal, BigDecimal paidTotal) {
}
