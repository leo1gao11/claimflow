package com.leogao.claimflow.processing;

import com.leogao.claimflow.claim.Claim;
import com.leogao.claimflow.claim.ClaimRepository;
import com.leogao.claimflow.claim.ClaimStatus;
import com.leogao.claimflow.messaging.InvalidClaimEventException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

@Service
public class ClaimProcessor {

    private static final Logger log = LoggerFactory.getLogger(ClaimProcessor.class);

    private final ClaimRepository claims;
    private final FeeScheduleService feeSchedule;
    private final AdjudicationRules rules;
    private final Clock clock;

    public ClaimProcessor(ClaimRepository claims, FeeScheduleService feeSchedule,
                          AdjudicationRules rules, Clock clock) {
        this.claims = claims;
        this.feeSchedule = feeSchedule;
        this.rules = rules;
        this.clock = clock;
    }

    /**
     * Idempotent: a claim that is no longer RECEIVED is skipped, so redelivered or re-published
     * messages are harmless. Concurrent updates are caught by the optimistic lock (@Version)
     * and retried by the Kafka error handler.
     */
    @Transactional
    public void process(UUID claimId) {
        Claim claim = claims.findById(claimId)
                .orElseThrow(() -> new InvalidClaimEventException("Unknown claim " + claimId));
        if (claim.getStatus() != ClaimStatus.RECEIVED) {
            log.debug("Claim {} already {}, skipping", claimId, claim.getStatus());
            return;
        }

        var feeMax = feeSchedule.maxAllowed(claim.getProcedureCode());
        boolean duplicate = claims.existsByMemberIdAndProviderIdAndProcedureCodeAndServiceDateAndStatusAndIdNot(
                claim.getMemberId(), claim.getProviderId(), claim.getProcedureCode(), claim.getServiceDate(),
                ClaimStatus.PROCESSED, claim.getId());

        Instant now = clock.instant();
        Decision decision = rules.decide(claim.getServiceDate(), claim.getCreatedAt().atZone(ZoneOffset.UTC).toLocalDate(),
                claim.getBilledAmount(), feeMax, duplicate);

        switch (decision) {
            case Decision.Approved a -> claim.process(a.allowedAmount(), a.paidAmount(), now);
            case Decision.Rejected r -> claim.reject(r.reason(), now);
        }
        log.info("Claim {} -> {}", claimId, claim.getStatus());
    }
}
