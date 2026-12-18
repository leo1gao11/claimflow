package com.leogao.claimflow.claim;

public enum ClaimStatus {
    /** Persisted and waiting for asynchronous processing. */
    RECEIVED,
    /** Adjudicated and priced. */
    PROCESSED,
    /** Failed a business rule (unknown procedure code, duplicate, late filing...). */
    REJECTED,
    /** Processing kept failing technically; the event is parked in the dead-letter queue. */
    FAILED
}
