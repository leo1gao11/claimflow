package com.leogao.claimflow.claim;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record ClaimResponse(
        UUID id,
        String claimNumber,
        String memberId,
        String providerId,
        String procedureCode,
        String diagnosisCode,
        LocalDate serviceDate,
        BigDecimal billedAmount,
        BigDecimal allowedAmount,
        BigDecimal paidAmount,
        ClaimStatus status,
        String rejectionReason,
        Instant createdAt,
        Instant processedAt
) {
    public static ClaimResponse from(Claim c) {
        return new ClaimResponse(c.getId(), c.getClaimNumber(), c.getMemberId(), c.getProviderId(),
                c.getProcedureCode(), c.getDiagnosisCode(), c.getServiceDate(), c.getBilledAmount(),
                c.getAllowedAmount(), c.getPaidAmount(), c.getStatus(), c.getRejectionReason(),
                c.getCreatedAt(), c.getProcessedAt());
    }
}
