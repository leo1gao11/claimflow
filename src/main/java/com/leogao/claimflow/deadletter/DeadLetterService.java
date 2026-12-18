package com.leogao.claimflow.deadletter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.leogao.claimflow.claim.Claim;
import com.leogao.claimflow.claim.ClaimRepository;
import com.leogao.claimflow.claim.ClaimStatus;
import com.leogao.claimflow.claim.PageResponse;
import com.leogao.claimflow.common.ApiException;
import com.leogao.claimflow.messaging.ClaimEvent;
import com.leogao.claimflow.messaging.ClaimReadyForProcessing;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

@Service
public class DeadLetterService {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterService.class);

    private final DeadLetterRepository deadLetters;
    private final ClaimRepository claims;
    private final ObjectMapper mapper;
    private final ApplicationEventPublisher events;
    private final Clock clock;

    public DeadLetterService(DeadLetterRepository deadLetters, ClaimRepository claims, ObjectMapper mapper,
                             ApplicationEventPublisher events, Clock clock) {
        this.deadLetters = deadLetters;
        this.claims = claims;
        this.mapper = mapper;
        this.events = events;
        this.clock = clock;
    }

    /**
     * Stores a record from the dead-letter topic so operators can inspect and replay it,
     * and marks the related claim FAILED so it is visible in queries and not swept again.
     */
    @Transactional
    public void record(ConsumerRecord<String, String> record) {
        String sourceTopic = header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC, record.topic());
        // Spring Kafka writes the original partition / offset as big-endian int / long bytes.
        byte[] p = rawHeader(record, KafkaHeaders.DLT_ORIGINAL_PARTITION);
        byte[] o = rawHeader(record, KafkaHeaders.DLT_ORIGINAL_OFFSET);
        int partition = p != null && p.length == Integer.BYTES ? ByteBuffer.wrap(p).getInt() : record.partition();
        long offset = o != null && o.length == Long.BYTES ? ByteBuffer.wrap(o).getLong() : record.offset();
        if (deadLetters.existsBySourceTopicAndPartitionAndOffset(sourceTopic, partition, offset)) {
            return; // DLT redelivery
        }

        Instant now = clock.instant();
        UUID claimId = claimIdOf(record.value());
        String exceptionClass = header(record, KafkaHeaders.DLT_EXCEPTION_FQCN, null);
        String error = header(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE, null);
        deadLetters.save(new DeadLetter(claimId, sourceTopic, partition, offset, record.key(),
                record.value(), exceptionClass, error, now));

        if (claimId != null) {
            claims.findById(claimId)
                    .filter(c -> c.getStatus() == ClaimStatus.RECEIVED)
                    .ifPresent(c -> c.fail("PROCESSING_FAILED", now));
        }
        log.warn("Dead letter stored for claim {} ({}: {})", claimId, exceptionClass, error);
    }

    @Transactional(readOnly = true)
    public PageResponse<DeadLetterResponse> listOpen(int page, int size) {
        return PageResponse.of(deadLetters.findByReplayedAtIsNullOrderByFailedAtDesc(PageRequest.of(page, size))
                .map(DeadLetterResponse::from));
    }

    /**
     * Sends a failed claim through the pipeline again, typically after the bug or outage
     * that caused the failure has been fixed.
     */
    @Transactional
    public DeadLetterResponse replay(long id) {
        DeadLetter dl = deadLetters.findById(id).orElseThrow(() -> ApiException.notFound("Dead letter " + id));
        if (dl.getReplayedAt() != null) {
            throw ApiException.conflict("ALREADY_REPLAYED", "Dead letter " + id + " was already replayed");
        }
        if (dl.getClaimId() == null) {
            throw ApiException.conflict("NOT_REPLAYABLE", "Dead letter " + id + " does not reference a claim");
        }
        Claim claim = claims.findById(dl.getClaimId())
                .orElseThrow(() -> ApiException.conflict("NOT_REPLAYABLE", "Claim " + dl.getClaimId() + " does not exist"));

        Instant now = clock.instant();
        if (claim.getStatus() == ClaimStatus.FAILED) {
            claim.resetForReplay(now);
        }
        if (claim.getStatus() == ClaimStatus.RECEIVED) {
            claim.markPublished(now);
            events.publishEvent(new ClaimReadyForProcessing(claim.getId(), claim.getMemberId()));
        }
        dl.markReplayed(now);
        return DeadLetterResponse.from(dl);
    }

    private UUID claimIdOf(String payload) {
        if (payload == null) {
            return null;
        }
        try {
            return mapper.readValue(payload, ClaimEvent.class).claimId();
        } catch (Exception e) {
            return null; // poison message: keep it, but there is no claim to update
        }
    }

    private static String header(ConsumerRecord<?, ?> record, String name, String fallback) {
        Header h = record.headers().lastHeader(name);
        return h == null ? fallback : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static byte[] rawHeader(ConsumerRecord<?, ?> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? null : h.value();
    }
}
