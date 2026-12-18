package com.leogao.claimflow.claim;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/claims")
public class ClaimController {

    private final ClaimService service;

    public ClaimController(ClaimService service) {
        this.service = service;
    }

    /** 201 when the claim is new, 200 when the same claim was already submitted. */
    @PostMapping
    public ResponseEntity<ClaimResponse> submit(@Valid @RequestBody ClaimSubmission submission) {
        ClaimService.IngestResult result = service.ingest(submission);
        return ResponseEntity.status(result.created() ? HttpStatus.CREATED : HttpStatus.OK)
                .body(ClaimResponse.from(result.claim()));
    }

    @PostMapping("/batch")
    public List<BatchItemResult> submitBatch(
            @RequestBody @NotEmpty @Size(max = 500) List<@Valid ClaimSubmission> submissions) {
        return service.ingestBatch(submissions);
    }

    @GetMapping("/{id}")
    public ClaimResponse get(@PathVariable UUID id) {
        return ClaimResponse.from(service.get(id));
    }

    @GetMapping
    public PageResponse<ClaimResponse> search(
            @RequestParam(required = false) String memberId,
            @RequestParam(required = false) String providerId,
            @RequestParam(required = false) ClaimStatus status,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate serviceFrom,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate serviceTo,
            @RequestParam(defaultValue = "0") @Min(0) int page,
            @RequestParam(defaultValue = "20") @Min(1) @Max(200) int size) {
        return service.search(new ClaimSearch(memberId, providerId, status, serviceFrom, serviceTo), page, size);
    }
}
