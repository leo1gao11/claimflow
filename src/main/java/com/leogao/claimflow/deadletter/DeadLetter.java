package com.leogao.claimflow.deadletter;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "dead_letters")
public class DeadLetter {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "claim_id")
    private UUID claimId;

    @Column(name = "source_topic", nullable = false)
    private String sourceTopic;

    @Column(name = "kafka_partition", nullable = false)
    private int partition;

    @Column(name = "kafka_offset", nullable = false)
    private long offset;

    @Column(name = "message_key")
    private String messageKey;

    @Column(columnDefinition = "text")
    private String payload;

    @Column(name = "exception_class")
    private String exceptionClass;

    @Column(name = "error_message", columnDefinition = "text")
    private String errorMessage;

    @Column(name = "failed_at", nullable = false)
    private Instant failedAt;

    @Column(name = "replayed_at")
    private Instant replayedAt;

    protected DeadLetter() {
    }

    public DeadLetter(UUID claimId, String sourceTopic, int partition, long offset, String messageKey,
                      String payload, String exceptionClass, String errorMessage, Instant failedAt) {
        this.claimId = claimId;
        this.sourceTopic = sourceTopic;
        this.partition = partition;
        this.offset = offset;
        this.messageKey = messageKey;
        this.payload = payload;
        this.exceptionClass = exceptionClass;
        this.errorMessage = errorMessage;
        this.failedAt = failedAt;
    }

    public void markReplayed(Instant now) {
        this.replayedAt = now;
    }

    public Long getId() { return id; }
    public UUID getClaimId() { return claimId; }
    public String getSourceTopic() { return sourceTopic; }
    public int getPartition() { return partition; }
    public long getOffset() { return offset; }
    public String getMessageKey() { return messageKey; }
    public String getPayload() { return payload; }
    public String getExceptionClass() { return exceptionClass; }
    public String getErrorMessage() { return errorMessage; }
    public Instant getFailedAt() { return failedAt; }
    public Instant getReplayedAt() { return replayedAt; }
}
