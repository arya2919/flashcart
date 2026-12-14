package com.flashcart.order.api.dto;

import java.util.List;

public record CreateOrderRequest(
        String expectedCurrency,
        List<CreateOrderItemRequest> items
) {
    public CreateOrderRequest(List<CreateOrderItemRequest> items) {
        this(null, items);
    }
}
