package com.flashcart.cart.catalog;

import java.util.Optional;
import java.util.UUID;

public interface CatalogClient {

    Optional<CatalogProductSnapshot> fetchActiveProduct(UUID productId);
}
