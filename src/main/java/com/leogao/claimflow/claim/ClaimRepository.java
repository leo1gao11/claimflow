package com.leogao.claimflow.claim;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ClaimRepository extends JpaRepository<Claim, UUID>, JpaSpecificationExecutor<Claim> {

    Optional<Claim> findByClaimNumber(String claimNumber);

    /** Uses idx_claims_duplicate_check. */
    boolean existsByMemberIdAndProviderIdAndProcedureCodeAndServiceDateAndStatusAndIdNot(
            String memberId, String providerId, String procedureCode, LocalDate serviceDate,
            ClaimStatus status, UUID id);

    /**
     * Claims still waiting for processing whose last publish is older than {@code cutoff}.
     * Uses the partial index idx_claims_pending. SKIP LOCKED lets several app instances
     * run the sweeper at the same time without picking the same rows.
     */
    @Query(value = """
            select * from claims
            where status = 'RECEIVED'
              and coalesce(last_published_at, created_at) < :cutoff
            order by coalesce(last_published_at, created_at)
            limit :limit
            for update skip locked
            """, nativeQuery = true)
    List<Claim> lockStaleReceived(@Param("cutoff") Instant cutoff, @Param("limit") int limit);
}
