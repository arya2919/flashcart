package com.flashcart.inventory.api.error;

import org.springframework.http.HttpStatus;

public class InventoryException extends RuntimeException {

    private final HttpStatus status;
    private final String errorCode;
    private final String sku;

    public InventoryException(HttpStatus status, String errorCode, String message) {
        this(status, errorCode, message, null, null);
    }

    public InventoryException(HttpStatus status, String errorCode, String message, String sku) {
        this(status, errorCode, message, sku, null);
    }

    public InventoryException(HttpStatus status, String errorCode, String message, String sku, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.errorCode = errorCode;
        this.sku = sku;
    }

    public HttpStatus getStatus() {
        return status;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public String getSku() {
        return sku;
    }
}
