package com.flashcart.search.reindex;

import java.util.UUID;

public interface CatalogExportClient {

    CatalogExportBatch exportBatch(UUID afterId, int limit);

    CatalogExportCounts fetchCounts();
}
