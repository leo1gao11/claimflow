package com.leogao.claimflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.leogao.claimflow.claim.Claim;
import com.leogao.claimflow.claim.ClaimRepository;
import com.leogao.claimflow.claim.ClaimStatus;
import com.leogao.claimflow.claim.ClaimSubmission;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "claimflow.sweeper.interval=500ms",
        "claimflow.sweeper.stale-after=2s"
})
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
class ClaimPipelineIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper mapper;
    @Autowired ClaimRepository claims;
    @Autowired StringRedisTemplate redis;

    private final LocalDate today = LocalDate.now(ZoneOffset.UTC);

    private Map<String, Object> claim(String member, String provider, String cpt, LocalDate serviceDate, String billed) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("claimNumber", "CLM-" + UUID.randomUUID());
        body.put("memberId", member);
        body.put("providerId", provider);
        body.put("procedureCode", cpt);
        body.put("diagnosisCode", "J06.9");
        body.put("serviceDate", serviceDate.toString());
        body.put("billedAmount", new BigDecimal(billed));
        return body;
    }

    private MvcResult submit(Map<String, Object> body, int expectedStatus) throws Exception {
        return mvc.perform(post("/api/claims").contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(body)))
                .andExpect(status().is(expectedStatus))
                .andReturn();
    }

    private UUID submitNew(Map<String, Object> body) throws Exception {
        JsonNode json = mapper.readTree(submit(body, 201).getResponse().getContentAsString());
        assertThat(json.get("status").asText()).isEqualTo("RECEIVED");
        return UUID.fromString(json.get("id").asText());
    }

    private Claim awaitFinal(UUID id) {
        return await().atMost(TIMEOUT).until(
                () -> claims.findById(id).orElseThrow(),
                c -> c.getStatus() != ClaimStatus.RECEIVED);
    }

    private static String member() {
        return "M-" + UUID.randomUUID();
    }

    @Test
    void validClaimIsProcessedAndPriced() throws Exception {
        UUID id = submitNew(claim(member(), "P-100", "99213", today.minusDays(5), "200.00"));

        Claim done = awaitFinal(id);

        assertThat(done.getStatus()).isEqualTo(ClaimStatus.PROCESSED);
        assertThat(done.getAllowedAmount()).isEqualByComparingTo("110.00"); // capped by fee schedule
        assertThat(done.getPaidAmount()).isEqualByComparingTo("88.00");     // 80% plan share
        mvc.perform(get("/api/claims/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSED"))
                .andExpect(jsonPath("$.paidAmount").value(88.00));
    }

    @Test
    void unknownProcedureCodeIsRejected() throws Exception {
        UUID id = submitNew(claim(member(), "P-100", "12345", today.minusDays(1), "75.00"));

        Claim done = awaitFinal(id);

        assertThat(done.getStatus()).isEqualTo(ClaimStatus.REJECTED);
        assertThat(done.getRejectionReason()).isEqualTo("UNKNOWN_PROCEDURE_CODE");
        assertThat(done.getPaidAmount()).isNull();
    }

    @Test
    void lateClaimIsRejected() throws Exception {
        UUID id = submitNew(claim(member(), "P-100", "99213", today.minusDays(400), "75.00"));

        assertThat(awaitFinal(id).getRejectionReason()).isEqualTo("TIMELY_FILING_EXCEEDED");
    }

    @Test
    void resubmittingTheSameClaimIsIdempotent() throws Exception {
        Map<String, Object> body = claim(member(), "P-200", "85025", today.minusDays(2), "20.00");
        UUID id = submitNew(body);

        JsonNode again = mapper.readTree(submit(body, 200).getResponse().getContentAsString());
        assertThat(again.get("id").asText()).isEqualTo(id.toString());

        body.put("billedAmount", new BigDecimal("21.00"));
        mvc.perform(post("/api/claims").contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(body)))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CLAIM_NUMBER_CONFLICT"));
    }

    @Test
    void sameServiceBilledTwiceIsRejectedAsDuplicate() throws Exception {
        String member = member();
        LocalDate date = today.minusDays(7);
        UUID first = submitNew(claim(member, "P-300", "93000", date, "30.00"));
        assertThat(awaitFinal(first).getStatus()).isEqualTo(ClaimStatus.PROCESSED);

        UUID second = submitNew(claim(member, "P-300", "93000", date, "30.00"));

        Claim dup = awaitFinal(second);
        assertThat(dup.getStatus()).isEqualTo(ClaimStatus.REJECTED);
        assertThat(dup.getRejectionReason()).isEqualTo("DUPLICATE_CLAIM");
    }

    @Test
    void invalidClaimIsRejectedAtTheApi() throws Exception {
        Map<String, Object> body = claim(member(), "P-100", "ABC", today.plusDays(3), "-1");

        mvc.perform(post("/api/claims").contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(body)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"));
    }

    @Test
    void batchIngestionReportsEachItem() throws Exception {
        Map<String, Object> a = claim(member(), "P-400", "80053", today.minusDays(1), "15.00");
        Map<String, Object> b = claim(member(), "P-400", "36415", today.minusDays(1), "3.00");
        submit(a, 201);

        mvc.perform(post("/api/claims/batch").contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(List.of(a, b))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].outcome").value("ALREADY_EXISTS"))
                .andExpect(jsonPath("$[1].outcome").value("CREATED"));
    }

    @Test
    void lostMessageIsRecoveredByTheSweeper() {
        // Simulates a crash between the DB commit and the Kafka send: the claim exists but no event was sent.
        Instant longAgo = Instant.now().minus(Duration.ofHours(1));
        Claim orphan = Claim.received(new ClaimSubmission("CLM-" + UUID.randomUUID(), member(), "P-500", "99214",
                "I10", today.minusDays(3), new BigDecimal("100.00")), longAgo);
        orphan.markPublished(longAgo);
        claims.saveAndFlush(orphan);

        Claim done = awaitFinal(orphan.getId());

        assertThat(done.getStatus()).isEqualTo(ClaimStatus.PROCESSED);
        assertThat(done.getPublishAttempts()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void searchFiltersByMemberAndStatus() throws Exception {
        String member = member();
        UUID id = submitNew(claim(member, "P-600", "71046", today.minusDays(4), "60.00"));
        awaitFinal(id);

        mvc.perform(get("/api/claims").param("memberId", member).param("status", "PROCESSED"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalItems").value(1))
                .andExpect(jsonPath("$.items[0].id").value(id.toString()));
    }

    @Test
    void analyticsSummaryIsComputedAndCachedInRedis() throws Exception {
        // A service date no other test uses, so the numbers are exact.
        LocalDate day = today.minusDays(200);
        UUID ok = submitNew(claim(member(), "P-700", "99214", day, "100.00"));
        UUID bad = submitNew(claim(member(), "P-700", "00000", day, "100.00"));
        awaitFinal(ok);
        awaitFinal(bad);

        mvc.perform(get("/api/analytics/summary").param("from", day.toString()).param("to", day.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalClaims").value(2))
                .andExpect(jsonPath("$.processed").value(1))
                .andExpect(jsonPath("$.rejected").value(1))
                .andExpect(jsonPath("$.paidTotal").value(80.00))
                .andExpect(jsonPath("$.rejectionRate").value(0.5));

        assertThat(redis.hasKey("claimflow:analytics-summary::" + day + ":" + day)).isTrue();

        // A new claim does not show up until the cache entry expires (TTL), by design.
        awaitFinal(submitNew(claim(member(), "P-700", "99213", day, "50.00")));
        mvc.perform(get("/api/analytics/summary").param("from", day.toString()).param("to", day.toString()))
                .andExpect(jsonPath("$.totalClaims").value(2));

        mvc.perform(get("/api/analytics/top-providers")
                        .param("from", day.toString()).param("to", day.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.providers[0].providerId").value("P-700"))
                .andExpect(jsonPath("$.providers[0].claims").value(2));
    }

    @Test
    void analyticsRejectsInvertedRange() throws Exception {
        mvc.perform(get("/api/analytics/summary").param("from", "2025-02-01").param("to", "2025-01-01"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_RANGE"));
    }
}
