package com.leogao.claimflow;

import com.leogao.claimflow.processing.AdjudicationRules;
import com.leogao.claimflow.processing.Decision;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AdjudicationRulesTest {

    private final AdjudicationRules rules = new AdjudicationRules(new BigDecimal("0.20"), 365);
    private final LocalDate today = LocalDate.of(2025, 6, 1);

    @Test
    void allowedIsCappedAtFeeScheduleAndPlanPaysItsShare() {
        Decision d = rules.decide(today.minusDays(3), today, new BigDecimal("200.00"),
                Optional.of(new BigDecimal("110.00")), false);

        assertThat(d).isEqualTo(new Decision.Approved(new BigDecimal("110.00"), new BigDecimal("88.00")));
    }

    @Test
    void billedBelowFeeScheduleIsAllowedInFull() {
        Decision d = rules.decide(today, today, new BigDecimal("50.55"),
                Optional.of(new BigDecimal("110.00")), false);

        assertThat(d).isEqualTo(new Decision.Approved(new BigDecimal("50.55"), new BigDecimal("40.44")));
    }

    @Test
    void paidAmountIsRoundedHalfUp() {
        // 0.05 * 0.8 = 0.04 ; 10.01 * 0.8 = 8.008 -> 8.01
        Decision d = rules.decide(today, today, new BigDecimal("10.01"),
                Optional.of(new BigDecimal("100.00")), false);

        assertThat(((Decision.Approved) d).paidAmount()).isEqualByComparingTo("8.01");
    }

    @Test
    void unknownProcedureCodeIsRejected() {
        assertThat(rules.decide(today, today, BigDecimal.TEN, Optional.empty(), false))
                .isEqualTo(new Decision.Rejected(AdjudicationRules.UNKNOWN_PROCEDURE_CODE));
    }

    @Test
    void duplicateIsRejected() {
        assertThat(rules.decide(today, today, BigDecimal.TEN, Optional.of(BigDecimal.TEN), true))
                .isEqualTo(new Decision.Rejected(AdjudicationRules.DUPLICATE_CLAIM));
    }

    @Test
    void claimFiledAfterTheDeadlineIsRejected() {
        assertThat(rules.decide(today.minusDays(366), today, BigDecimal.TEN, Optional.of(BigDecimal.TEN), false))
                .isEqualTo(new Decision.Rejected(AdjudicationRules.TIMELY_FILING_EXCEEDED));
        assertThat(rules.decide(today.minusDays(365), today, BigDecimal.TEN, Optional.of(BigDecimal.TEN), false))
                .isInstanceOf(Decision.Approved.class);
    }

    @Test
    void timelyFilingIsCheckedBeforeEverythingElse() {
        assertThat(rules.decide(today.minusYears(2), today, BigDecimal.TEN, Optional.empty(), true))
                .isEqualTo(new Decision.Rejected(AdjudicationRules.TIMELY_FILING_EXCEEDED));
    }

    @Test
    void coinsuranceMustBeAFraction() {
        assertThatThrownBy(() -> new AdjudicationRules(new BigDecimal("1.5"), 365))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
