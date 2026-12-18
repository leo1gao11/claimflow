package com.leogao.claimflow.claim;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PastOrPresent;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * A claim as submitted by a payer feed or clearinghouse.
 */
public record ClaimSubmission(
        @NotBlank @Size(max = 64) String claimNumber,
        @NotBlank @Size(max = 64) String memberId,
        @NotBlank @Size(max = 64) String providerId,
        @NotNull @Pattern(regexp = "\\d{5}", message = "must be a 5-digit CPT code") String procedureCode,
        @NotNull @Pattern(regexp = "[A-TV-Z][0-9][0-9A-Z](\\.[0-9A-Z]{1,4})?", message = "must be an ICD-10 code")
        String diagnosisCode,
        @NotNull @PastOrPresent LocalDate serviceDate,
        @NotNull @DecimalMin("0.01") @Digits(integer = 10, fraction = 2) BigDecimal billedAmount
) {
}
