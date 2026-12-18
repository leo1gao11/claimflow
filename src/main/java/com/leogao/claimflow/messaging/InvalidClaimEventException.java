package com.leogao.claimflow.messaging;

/**
 * A message that can never succeed (malformed JSON, unknown claim). Not retried:
 * it goes straight to the dead-letter topic.
 */
public class InvalidClaimEventException extends RuntimeException {

    public InvalidClaimEventException(String message) {
        super(message);
    }

    public InvalidClaimEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
