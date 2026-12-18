package com.leogao.claimflow.analytics;

import java.time.LocalDate;
import java.util.List;

public record ProviderRanking(LocalDate from, LocalDate to, int limit, List<ProviderStat> providers) {
}
