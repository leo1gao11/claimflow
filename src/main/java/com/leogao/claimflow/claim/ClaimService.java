package com.leogao.claimflow.claim;

import com.leogao.claimflow.common.ApiException;
import com.leogao.claimflow.messaging.ClaimReadyForProcessing;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class ClaimService {

    private final ClaimRepository claims;
    private final TransactionTemplate tx;
    private final ApplicationEventPublisher events;
    private final Clock clock;

    public ClaimService(ClaimRepository claims, TransactionTemplate tx,
                        ApplicationEventPublisher events, Clock clock) {
        this.claims = claims;
        this.tx = tx;
        this.events = events;
        this.clock = clock;
    }

    public record IngestResult(Claim claim, boolean created) {
    }

    /**
     * Stores a claim and schedules it for asynchronous processing.
     * <p>
     * Idempotent on {@code claimNumber}: re-sending the same claim returns the stored one;
     * re-using a claim number for different content is a conflict.
     */
    public IngestResult ingest(ClaimSubmission submission) {
        var existing = claims.findByClaimNumber(submission.claimNumber());
        if (existing.isPresent()) {
            return duplicateOf(existing.get(), submission);
        }
        try {
            Claim saved = tx.execute(status -> {
                Instant now = clock.instant();
                Claim claim = Claim.received(submission, now);
                claim.markPublished(now);
                claims.saveAndFlush(claim);
                // Delivered to Kafka only after this transaction commits (see ClaimEventPublisher).
                events.publishEvent(new ClaimReadyForProcessing(claim.getId(), claim.getMemberId()));
                return claim;
            });
            return new IngestResult(saved, true);
        } catch (DataIntegrityViolationException race) {
            // Another request inserted the same claim number between our check and insert.
            Claim winner = claims.findByClaimNumber(submission.claimNumber()).orElseThrow(() -> race);
            return duplicateOf(winner, submission);
        }
    }

    public List<BatchItemResult> ingestBatch(List<ClaimSubmission> submissions) {
        List<BatchItemResult> results = new ArrayList<>(submissions.size());
        for (ClaimSubmission s : submissions) {
            try {
                IngestResult r = ingest(s);
                results.add(new BatchItemResult(s.claimNumber(), r.claim().getId(),
                        r.created() ? BatchItemResult.Outcome.CREATED : BatchItemResult.Outcome.ALREADY_EXISTS, null));
            } catch (ApiException e) {
                results.add(new BatchItemResult(s.claimNumber(), null, BatchItemResult.Outcome.ERROR, e.code()));
            }
        }
        return results;
    }

    @Transactional(readOnly = true)
    public Claim get(UUID id) {
        return claims.findById(id).orElseThrow(() -> ApiException.notFound("Claim " + id));
    }

    @Transactional(readOnly = true)
    public PageResponse<ClaimResponse> search(ClaimSearch query, int page, int size) {
        if (query.serviceFrom() != null && query.serviceTo() != null
                && query.serviceFrom().isAfter(query.serviceTo())) {
            throw ApiException.badRequest("INVALID_RANGE", "serviceFrom must not be after serviceTo");
        }
        var pageable = PageRequest.of(page, size,
                Sort.by(Sort.Order.desc("serviceDate"), Sort.Order.asc("id")));
        return PageResponse.of(claims.findAll(ClaimSpecifications.matching(query), pageable)
                .map(ClaimResponse::from));
    }

    private static IngestResult duplicateOf(Claim existing, ClaimSubmission submission) {
        if (!existing.sameContentAs(submission)) {
            throw ApiException.conflict("CLAIM_NUMBER_CONFLICT",
                    "Claim number " + submission.claimNumber() + " already exists with different content");
        }
        return new IngestResult(existing, false);
    }
}
