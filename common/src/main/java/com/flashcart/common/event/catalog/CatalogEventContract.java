package com.flashcart.common.event.catalog;

public final class CatalogEventContract {

    public static final String TOPIC_PRODUCT_V1 = "catalog.product.v1";
    public static final String SOURCE_CATALOG_SERVICE = "catalog-service";
    public static final String AGGREGATE_TYPE_PRODUCT = "Product";
    public static final int SCHEMA_VERSION_V1 = 1;

    public static final String EVENT_PRODUCT_CREATED = "ProductCreated";
    public static final String EVENT_PRODUCT_UPDATED = "ProductUpdated";
    public static final String EVENT_PRODUCT_DEACTIVATED = "ProductDeactivated";

    private CatalogEventContract() {
    }
}
