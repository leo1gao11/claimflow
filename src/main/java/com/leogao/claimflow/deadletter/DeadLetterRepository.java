package com.leogao.claimflow.deadletter;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface DeadLetterRepository extends JpaRepository<DeadLetter, Long> {

    Page<DeadLetter> findByReplayedAtIsNullOrderByFailedAtDesc(Pageable pageable);

    List<DeadLetter> findByClaimId(UUID claimId);

    boolean existsBySourceTopicAndPartitionAndOffset(String sourceTopic, int partition, long offset);
}
