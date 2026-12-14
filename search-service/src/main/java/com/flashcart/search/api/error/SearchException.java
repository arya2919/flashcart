package com.flashcart.search.api.error;

import org.springframework.http.HttpStatus;

public class SearchException extends RuntimeException {

    private final HttpStatus status;
    private final String errorCode;

    public SearchException(HttpStatus status, String errorCode, String message) {
        super(message);
        this.status = status;
        this.errorCode = errorCode;
    }

    public SearchException(HttpStatus status, String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.errorCode = errorCode;
    }

    public HttpStatus getStatus() {
        return status;
    }

    public String getErrorCode() {
        return errorCode;
    }
}
