package com.leogao.claimflow.claim;

import java.time.LocalDate;

public record ClaimSearch(String memberId, String providerId, ClaimStatus status,
                          LocalDate serviceFrom, LocalDate serviceTo) {
}
