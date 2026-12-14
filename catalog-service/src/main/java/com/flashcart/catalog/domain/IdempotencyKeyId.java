package com.flashcart.catalog.domain;

import java.io.Serializable;
import java.util.Objects;

public class IdempotencyKeyId implements Serializable {

    private String key;
    private String operation;

    public IdempotencyKeyId() {
    }

    public IdempotencyKeyId(String key, String operation) {
        this.key = key;
        this.operation = operation;
    }

    public String getKey() {
        return key;
    }

    public String getOperation() {
        return operation;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof IdempotencyKeyId that)) {
            return false;
        }
        return Objects.equals(key, that.key) && Objects.equals(operation, that.operation);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, operation);
    }
}
