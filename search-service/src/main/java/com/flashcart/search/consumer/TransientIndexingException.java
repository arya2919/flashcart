package com.flashcart.search.consumer;

public class TransientIndexingException extends RuntimeException {

    public TransientIndexingException(String message, Throwable cause) {
        super(message, cause);
    }

    public TransientIndexingException(String message) {
        super(message);
    }
}
