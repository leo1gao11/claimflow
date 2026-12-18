package com.leogao.claimflow.messaging;

import com.leogao.claimflow.claim.Claim;
import com.leogao.claimflow.claim.ClaimRepository;
import com.leogao.claimflow.config.ClaimFlowProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Safety net for lost messages: finds claims that have been RECEIVED for longer than
 * {@code staleAfter} and publishes them again. The consumer ignores claims that are no longer
 * RECEIVED, so an extra copy of a message is harmless.
 */
@Component
@ConditionalOnProperty(prefix = "claimflow.sweeper", name = "enabled", havingValue = "true", matchIfMissing = true)
public class StuckClaimSweeper {

    private static final Logger log = LoggerFactory.getLogger(StuckClaimSweeper.class);

    private final ClaimRepository claims;
    private final ClaimEventPublisher publisher;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final ClaimFlowProperties.Sweeper config;

    public StuckClaimSweeper(ClaimRepository claims, ClaimEventPublisher publisher, TransactionTemplate tx,
                             Clock clock, ClaimFlowProperties props) {
        this.claims = claims;
        this.publisher = publisher;
        this.tx = tx;
        this.clock = clock;
        this.config = props.sweeper();
    }

    @Scheduled(fixedDelayString = "${claimflow.sweeper.interval}", initialDelayString = "${claimflow.sweeper.interval}")
    public void sweep() {
        List<ClaimReadyForProcessing> toSend = tx.execute(status -> {
            Instant now = clock.instant();
            List<ClaimReadyForProcessing> out = new ArrayList<>();
            for (Claim claim : claims.lockStaleReceived(now.minus(config.staleAfter()), config.batchSize())) {
                if (claim.getPublishAttempts() >= config.maxPublishAttempts()) {
                    claim.fail("PUBLISH_RETRIES_EXHAUSTED", now);
                    log.error("Claim {} could not be delivered after {} attempts", claim.getId(), claim.getPublishAttempts());
                } else {
                    claim.markPublished(now);
                    out.add(new ClaimReadyForProcessing(claim.getId(), claim.getMemberId()));
                }
            }
            return out;
        });
        if (toSend != null && !toSend.isEmpty()) {
            log.info("Re-publishing {} stuck claim(s)", toSend.size());
            toSend.forEach(e -> publisher.send(e.claimId(), e.memberId()));
        }
    }
}
