package com.leogao.claimflow.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Message on the claims topic. It carries only the claim id: the consumer always reads the
 * current state from PostgreSQL, so a stale or duplicated message cannot apply old data.
 */
public record ClaimEvent(UUID claimId, String memberId, String type, Instant occurredAt) {

    public static final String CLAIM_RECEIVED = "CLAIM_RECEIVED";
}
