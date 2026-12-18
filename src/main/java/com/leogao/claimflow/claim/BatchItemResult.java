package com.leogao.claimflow.claim;

import java.util.UUID;

public record BatchItemResult(String claimNumber, UUID id, Outcome outcome, String errorCode) {

    public enum Outcome { CREATED, ALREADY_EXISTS, ERROR }
}
