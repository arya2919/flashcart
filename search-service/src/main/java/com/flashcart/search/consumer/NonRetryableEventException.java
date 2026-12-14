package com.flashcart.search.consumer;

import com.flashcart.messaging.NonRetryableMessageException;

public class NonRetryableEventException extends NonRetryableMessageException {

    public NonRetryableEventException(String message) {
        super(message);
    }

    public NonRetryableEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
