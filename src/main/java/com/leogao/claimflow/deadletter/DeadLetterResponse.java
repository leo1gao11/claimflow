package com.leogao.claimflow.deadletter;

import java.time.Instant;
import java.util.UUID;

public record DeadLetterResponse(Long id, UUID claimId, String sourceTopic, int partition, long offset,
                                 String payload, String exceptionClass, String errorMessage,
                                 Instant failedAt, Instant replayedAt) {

    static DeadLetterResponse from(DeadLetter d) {
        return new DeadLetterResponse(d.getId(), d.getClaimId(), d.getSourceTopic(), d.getPartition(),
                d.getOffset(), d.getPayload(), d.getExceptionClass(), d.getErrorMessage(),
                d.getFailedAt(), d.getReplayedAt());
    }
}
