package com.flashcart.catalog.seed;

public record SeedResult(
        String databaseName,
        int categoriesInserted,
        int categoriesSkipped,
        int productsInserted,
        int productsSkipped,
        int productsConflicted,
        int outboxEventsInserted,
        long elapsedMillis
) {
    public double productsPerSecond() {
        if (elapsedMillis <= 0 || productsInserted == 0) {
            return 0.0;
        }
        return (productsInserted * 1000.0) / elapsedMillis;
    }

    public double totalRowsPerSecond() {
        long totalRows = (long) categoriesInserted + productsInserted + outboxEventsInserted;
        if (elapsedMillis <= 0 || totalRows == 0) {
            return 0.0;
        }
        return (totalRows * 1000.0) / elapsedMillis;
    }
}
