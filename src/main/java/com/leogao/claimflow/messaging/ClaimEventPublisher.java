package com.leogao.claimflow.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.leogao.claimflow.config.ClaimFlowProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.time.Clock;
import java.util.UUID;

/**
 * Sends claim events to Kafka.
 * <p>
 * Events are sent <em>after</em> the database commit, so a consumer never sees a claim that
 * was rolled back. If the send fails (or the process dies right after the commit), the claim
 * stays RECEIVED and {@link StuckClaimSweeper} sends it again. Together with an idempotent
 * consumer this gives at-least-once delivery without losing a claim.
 * <p>
 * The record key is the member id, so all claims of one member land on the same partition and
 * are processed in order — this is what makes duplicate detection deterministic.
 */
@Component
public class ClaimEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(ClaimEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final String topic;

    public ClaimEventPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                               Clock clock, ClaimFlowProperties props) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.clock = clock;
        this.topic = props.kafka().topic();
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onClaimReady(ClaimReadyForProcessing event) {
        send(event.claimId(), event.memberId());
    }

    public void send(UUID claimId, String memberId) {
        try {
            String payload = mapper.writeValueAsString(
                    new ClaimEvent(claimId, memberId, ClaimEvent.CLAIM_RECEIVED, clock.instant()));
            kafka.send(topic, memberId, payload).whenComplete((result, ex) -> {
                if (ex != null) {
                    log.warn("Could not publish claim {}; the sweeper will retry: {}", claimId, ex.toString());
                }
            });
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize claim event", e);
        } catch (RuntimeException e) {
            // e.g. metadata timeout while the broker is unreachable. The claim is already
            // committed, so we must not fail the caller; the sweeper picks it up later.
            log.warn("Could not publish claim {}; the sweeper will retry: {}", claimId, e.toString());
        }
    }
}
