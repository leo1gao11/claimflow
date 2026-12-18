package com.leogao.claimflow.claim;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

@Entity
@Table(name = "claims")
public class Claim {

    @Id
    private UUID id;

    @Column(name = "claim_number", nullable = false, updatable = false)
    private String claimNumber;

    @Column(name = "member_id", nullable = false, updatable = false)
    private String memberId;

    @Column(name = "provider_id", nullable = false, updatable = false)
    private String providerId;

    @Column(name = "procedure_code", nullable = false, updatable = false)
    private String procedureCode;

    @Column(name = "diagnosis_code", nullable = false, updatable = false)
    private String diagnosisCode;

    @Column(name = "service_date", nullable = false, updatable = false)
    private LocalDate serviceDate;

    @Column(name = "billed_amount", nullable = false, updatable = false, precision = 12, scale = 2)
    private BigDecimal billedAmount;

    @Column(name = "allowed_amount", precision = 12, scale = 2)
    private BigDecimal allowedAmount;

    @Column(name = "paid_amount", precision = 12, scale = 2)
    private BigDecimal paidAmount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ClaimStatus status;

    @Column(name = "rejection_reason")
    private String rejectionReason;

    @Column(name = "publish_attempts", nullable = false)
    private int publishAttempts;

    @Column(name = "last_published_at")
    private Instant lastPublishedAt;

    @Column(name = "processed_at")
    private Instant processedAt;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private long version;

    protected Claim() {
        // for JPA
    }

    public static Claim received(ClaimSubmission s, Instant now) {
        Claim c = new Claim();
        c.id = UUID.randomUUID();
        c.claimNumber = s.claimNumber();
        c.memberId = s.memberId();
        c.providerId = s.providerId();
        c.procedureCode = s.procedureCode();
        c.diagnosisCode = s.diagnosisCode();
        c.serviceDate = s.serviceDate();
        c.billedAmount = s.billedAmount();
        c.status = ClaimStatus.RECEIVED;
        c.createdAt = now;
        c.updatedAt = now;
        return c;
    }

    /** True if a re-submission with the same claim number carries the same content. */
    public boolean sameContentAs(ClaimSubmission s) {
        return memberId.equals(s.memberId())
                && providerId.equals(s.providerId())
                && procedureCode.equals(s.procedureCode())
                && diagnosisCode.equals(s.diagnosisCode())
                && serviceDate.equals(s.serviceDate())
                && billedAmount.compareTo(s.billedAmount()) == 0;
    }

    /** Records that an event for this claim is (about to be) handed to Kafka. */
    public void markPublished(Instant now) {
        this.publishAttempts++;
        this.lastPublishedAt = now;
        this.updatedAt = now;
    }

    public void process(BigDecimal allowed, BigDecimal paid, Instant now) {
        requireStatus(ClaimStatus.RECEIVED);
        this.allowedAmount = allowed;
        this.paidAmount = paid;
        this.status = ClaimStatus.PROCESSED;
        this.rejectionReason = null;
        this.processedAt = now;
        this.updatedAt = now;
    }

    public void reject(String reason, Instant now) {
        requireStatus(ClaimStatus.RECEIVED);
        this.status = ClaimStatus.REJECTED;
        this.rejectionReason = reason;
        this.processedAt = now;
        this.updatedAt = now;
    }

    public void fail(String reason, Instant now) {
        this.status = ClaimStatus.FAILED;
        this.rejectionReason = reason;
        this.updatedAt = now;
    }

    /** Moves a FAILED claim back into the pipeline after the underlying problem was fixed. */
    public void resetForReplay(Instant now) {
        requireStatus(ClaimStatus.FAILED);
        this.status = ClaimStatus.RECEIVED;
        this.rejectionReason = null;
        this.publishAttempts = 0;
        this.updatedAt = now;
    }

    private void requireStatus(ClaimStatus expected) {
        if (status != expected) {
            throw new IllegalStateException("Claim " + id + " is " + status + ", expected " + expected);
        }
    }

    public UUID getId() { return id; }
    public String getClaimNumber() { return claimNumber; }
    public String getMemberId() { return memberId; }
    public String getProviderId() { return providerId; }
    public String getProcedureCode() { return procedureCode; }
    public String getDiagnosisCode() { return diagnosisCode; }
    public LocalDate getServiceDate() { return serviceDate; }
    public BigDecimal getBilledAmount() { return billedAmount; }
    public BigDecimal getAllowedAmount() { return allowedAmount; }
    public BigDecimal getPaidAmount() { return paidAmount; }
    public ClaimStatus getStatus() { return status; }
    public String getRejectionReason() { return rejectionReason; }
    public int getPublishAttempts() { return publishAttempts; }
    public Instant getLastPublishedAt() { return lastPublishedAt; }
    public Instant getProcessedAt() { return processedAt; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
