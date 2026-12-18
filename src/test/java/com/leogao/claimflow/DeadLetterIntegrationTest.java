package com.leogao.claimflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.leogao.claimflow.claim.ClaimRepository;
import com.leogao.claimflow.claim.ClaimStatus;
import com.leogao.claimflow.config.ClaimFlowProperties;
import com.leogao.claimflow.deadletter.DeadLetter;
import com.leogao.claimflow.deadletter.DeadLetterRepository;
import com.leogao.claimflow.processing.FeeScheduleService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "claimflow.kafka.retry.initial-interval=100ms",
        "claimflow.kafka.retry.max-interval=200ms",
        "claimflow.sweeper.enabled=false"
})
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
class DeadLetterIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper mapper;
    @Autowired ClaimRepository claims;
    @Autowired DeadLetterRepository deadLetters;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired ClaimFlowProperties props;

    @MockitoBean FeeScheduleService feeSchedule;

    @Test
    void transientFailureIsRetriedThenDeadLetteredAndCanBeReplayed() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        when(feeSchedule.maxAllowed(anyString())).thenAnswer(inv -> {
            calls.incrementAndGet();
            throw new TransientDataAccessResourceException("database unavailable");
        });

        Map<String, Object> body = Map.of(
                "claimNumber", "CLM-" + UUID.randomUUID(),
                "memberId", "M-" + UUID.randomUUID(),
                "providerId", "P-900",
                "procedureCode", "99213",
                "diagnosisCode", "E11.9",
                "serviceDate", LocalDate.now(ZoneOffset.UTC).minusDays(1).toString(),
                "billedAmount", new BigDecimal("90.00"));
        JsonNode created = mapper.readTree(mvc.perform(post("/api/claims")
                        .contentType(MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(body)))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString());
        UUID id = UUID.fromString(created.get("id").asText());

        // 1 attempt + 3 retries, then the record goes to the DLT and the claim is marked FAILED.
        await().atMost(TIMEOUT).until(() -> claims.findById(id).orElseThrow().getStatus() == ClaimStatus.FAILED);
        assertThat(calls.get()).isEqualTo(1 + props.kafka().retry().maxRetries());
        List<DeadLetter> letters = await().atMost(TIMEOUT).until(() -> deadLetters.findByClaimId(id), l -> !l.isEmpty());
        assertThat(letters).hasSize(1);
        assertThat(letters.get(0).getErrorMessage()).contains("database unavailable");

        // The outage is over: replay the dead letter.
        // doReturn, not when(...): calling the mock inside when() would run the throwing answer.
        doReturn(Optional.of(new BigDecimal("110.00"))).when(feeSchedule).maxAllowed(anyString());
        mvc.perform(post("/api/admin/dead-letters/{id}/replay", letters.get(0).getId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.replayedAt").exists());

        await().atMost(TIMEOUT).until(() -> claims.findById(id).orElseThrow().getStatus() == ClaimStatus.PROCESSED);
        assertThat(claims.findById(id).orElseThrow().getPaidAmount()).isEqualByComparingTo("72.00");

        mvc.perform(post("/api/admin/dead-letters/{id}/replay", letters.get(0).getId()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("ALREADY_REPLAYED"));
    }

    @Test
    void poisonMessageGoesStraightToTheDeadLetterQueue() {
        String garbage = "not-json-" + UUID.randomUUID();
        kafka.send(props.kafka().topic(), "some-key", garbage);

        DeadLetter letter = await().atMost(TIMEOUT).until(
                () -> deadLetters.findAll().stream().filter(d -> garbage.equals(d.getPayload())).findFirst(),
                Optional::isPresent).orElseThrow();

        assertThat(letter.getClaimId()).isNull();
        assertThat(letter.getSourceTopic()).isEqualTo(props.kafka().topic());
    }
}
