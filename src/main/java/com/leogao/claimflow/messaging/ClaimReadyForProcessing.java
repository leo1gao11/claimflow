package com.leogao.claimflow.messaging;

import java.util.UUID;

/**
 * In-process signal that a claim should be sent to Kafka once the current transaction commits.
 */
public record ClaimReadyForProcessing(UUID claimId, String memberId) {
}
