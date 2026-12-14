package com.flashcart.payment.gateway.sim;

import org.springframework.http.HttpStatus;

public class SimGatewayException extends RuntimeException {

    private final HttpStatus status;
    private final String errorCode;

    public SimGatewayException(HttpStatus status, String errorCode, String message) {
        super(message);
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
