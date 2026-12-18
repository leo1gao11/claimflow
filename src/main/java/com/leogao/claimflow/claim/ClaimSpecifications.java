package com.leogao.claimflow.claim;

import org.springframework.data.jpa.domain.Specification;

import java.time.LocalDate;

final class ClaimSpecifications {

    private ClaimSpecifications() {
    }

    static Specification<Claim> matching(ClaimSearch q) {
        Specification<Claim> spec = (root, query, cb) -> cb.conjunction();
        if (q.memberId() != null) {
            spec = spec.and((root, query, cb) -> cb.equal(root.get("memberId"), q.memberId()));
        }
        if (q.providerId() != null) {
            spec = spec.and((root, query, cb) -> cb.equal(root.get("providerId"), q.providerId()));
        }
        if (q.status() != null) {
            spec = spec.and((root, query, cb) -> cb.equal(root.get("status"), q.status()));
        }
        if (q.serviceFrom() != null) {
            LocalDate from = q.serviceFrom();
            spec = spec.and((root, query, cb) -> cb.greaterThanOrEqualTo(root.get("serviceDate"), from));
        }
        if (q.serviceTo() != null) {
            LocalDate to = q.serviceTo();
            spec = spec.and((root, query, cb) -> cb.lessThanOrEqualTo(root.get("serviceDate"), to));
        }
        return spec;
    }
}
