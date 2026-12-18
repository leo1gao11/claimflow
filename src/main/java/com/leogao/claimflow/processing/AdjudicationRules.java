package com.leogao.claimflow.processing;

import com.leogao.claimflow.config.ClaimFlowProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Optional;

/**
 * Pure pricing / validation rules, with no I/O so they are trivial to unit test.
 * <ul>
 *   <li>a claim must be filed within {@code timelyFilingDays} of the service date;</li>
 *   <li>the procedure code must be on the fee schedule;</li>
 *   <li>the same member/provider/procedure/date may only be paid once;</li>
 *   <li>allowed = min(billed, fee-schedule maximum); paid = allowed × (1 − coinsurance).</li>
 * </ul>
 */
@Component
public class AdjudicationRules {

    public static final String TIMELY_FILING_EXCEEDED = "TIMELY_FILING_EXCEEDED";
    public static final String UNKNOWN_PROCEDURE_CODE = "UNKNOWN_PROCEDURE_CODE";
    public static final String DUPLICATE_CLAIM = "DUPLICATE_CLAIM";

    private final BigDecimal planShare;
    private final int timelyFilingDays;

    @Autowired
    public AdjudicationRules(ClaimFlowProperties props) {
        this(props.adjudication().coinsuranceRate(), props.adjudication().timelyFilingDays());
    }

    public AdjudicationRules(BigDecimal coinsuranceRate, int timelyFilingDays) {
        if (coinsuranceRate.signum() < 0 || coinsuranceRate.compareTo(BigDecimal.ONE) > 0) {
            throw new IllegalArgumentException("coinsuranceRate must be between 0 and 1");
        }
        this.planShare = BigDecimal.ONE.subtract(coinsuranceRate);
        this.timelyFilingDays = timelyFilingDays;
    }

    public Decision decide(LocalDate serviceDate, LocalDate receivedDate, BigDecimal billedAmount,
                           Optional<BigDecimal> feeScheduleMax, boolean duplicate) {
        if (ChronoUnit.DAYS.between(serviceDate, receivedDate) > timelyFilingDays) {
            return new Decision.Rejected(TIMELY_FILING_EXCEEDED);
        }
        if (feeScheduleMax.isEmpty()) {
            return new Decision.Rejected(UNKNOWN_PROCEDURE_CODE);
        }
        if (duplicate) {
            return new Decision.Rejected(DUPLICATE_CLAIM);
        }
        BigDecimal allowed = billedAmount.min(feeScheduleMax.get()).setScale(2, RoundingMode.HALF_UP);
        BigDecimal paid = allowed.multiply(planShare).setScale(2, RoundingMode.HALF_UP);
        return new Decision.Approved(allowed, paid);
    }
}
