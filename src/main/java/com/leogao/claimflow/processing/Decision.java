package com.leogao.claimflow.processing;

import java.math.BigDecimal;

public sealed interface Decision {

    record Approved(BigDecimal allowedAmount, BigDecimal paidAmount) implements Decision {
    }

    record Rejected(String reason) implements Decision {
    }
}
