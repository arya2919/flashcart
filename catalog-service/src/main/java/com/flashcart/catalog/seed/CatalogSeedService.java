package com.flashcart.catalog.seed;

import com.flashcart.catalog.seed.CatalogSeedDataGenerator.SeedCategory;
import com.flashcart.catalog.seed.CatalogSeedDataGenerator.SeedProduct;
import com.flashcart.common.event.catalog.CatalogEventContract;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class CatalogSeedService {

    private static final Logger log = LoggerFactory.getLogger(CatalogSeedService.class);
    private static final long SEED_ADVISORY_LOCK_KEY = 7461829301L;

    private static final String SQL_LOCK = "SELECT pg_advisory_xact_lock(?)";
    private static final String SQL_INSERT_CATEGORY =
            "INSERT INTO category (id, name, parent_id) VALUES (?, ?, ?) ON CONFLICT DO NOTHING";
    private static final String SQL_INSERT_PRODUCT =
            "INSERT INTO product (id, sku, name, description, price_cents, currency, category_id, status, version, created_at, updated_at) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, 'ACTIVE', 0, ?, ?) ON CONFLICT DO NOTHING";
    private static final String SQL_INSERT_OUTBOX =
            "INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload, created_at, published_at) "
                    + "VALUES (?, ?, ?, ?, CAST(? AS jsonb), ?, NULL) ON CONFLICT (id) DO NOTHING";

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final CatalogSeedDataGenerator generator;

    public CatalogSeedService(
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            CatalogSeedDataGenerator generator
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = transactionTemplate;
        this.generator = generator;
    }

    public SeedResult seed(int categoryCount, int productCount, int batchSize) {
        long startNanos = System.nanoTime();
        String dbName = jdbcTemplate.queryForObject("SELECT current_database()", String.class);

        List<SeedCategory> categories = generator.generateCategories(categoryCount);
        List<SeedProduct> products = generator.generateProducts(productCount, categories);

        int categoriesInserted = seedCategories(categories);
        int categoriesSkipped = categories.size() - categoriesInserted;

        int productsInserted = 0;
        int productsSkipped = 0;
        int productsConflicted = 0;
        int outboxEventsInserted = 0;

        for (int from = 0; from < products.size(); from += batchSize) {
            int to = Math.min(from + batchSize, products.size());
            List<SeedProduct> slice = products.subList(from, to);
            BatchOutcome outcome = seedProductBatch(slice);
            productsInserted += outcome.productsInserted();
            productsSkipped += outcome.productsSkipped();
            productsConflicted += outcome.productsConflicted();
            outboxEventsInserted += outcome.outboxEventsInserted();
        }

        long elapsedMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        SeedResult result = new SeedResult(
                dbName,
                categoriesInserted,
                categoriesSkipped,
                productsInserted,
                productsSkipped,
                productsConflicted,
                outboxEventsInserted,
                elapsedMillis
        );
        log.info(
                "Catalog seed completed db={} categoriesInserted={} categoriesSkipped={} productsInserted={} "
                        + "productsSkipped={} productsConflicted={} outboxEventsInserted={} elapsedMs={} "
                        + "productsPerSec={} totalRowsPerSec={}",
                result.databaseName(),
                result.categoriesInserted(),
                result.categoriesSkipped(),
                result.productsInserted(),
                result.productsSkipped(),
                result.productsConflicted(),
                result.outboxEventsInserted(),
                result.elapsedMillis(),
                String.format("%.1f", result.productsPerSecond()),
                String.format("%.1f", result.totalRowsPerSecond())
        );
        return result;
    }

    private int seedCategories(List<SeedCategory> categories) {
        Integer inserted = transactionTemplate.execute(status -> {
            jdbcTemplate.queryForObject(SQL_LOCK, Object.class, SEED_ADVISORY_LOCK_KEY);
            int[] counts = jdbcTemplate.batchUpdate(SQL_INSERT_CATEGORY, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    SeedCategory cat = categories.get(i);
                    ps.setObject(1, cat.id());
                    ps.setString(2, cat.name());
                    if (cat.parentId() != null) {
                        ps.setObject(3, cat.parentId());
                    } else {
                        ps.setNull(3, Types.OTHER);
                    }
                }

                @Override
                public int getBatchSize() {
                    return categories.size();
                }
            });
            return sumAffected(counts);
        });
        return inserted != null ? inserted : 0;
    }

    private BatchOutcome seedProductBatch(List<SeedProduct> batch) {
        BatchOutcome outcome = transactionTemplate.execute(status -> {
            jdbcTemplate.queryForObject(SQL_LOCK, Object.class, SEED_ADVISORY_LOCK_KEY);

            // Detect existing seeded rows vs. conflicting ID/SKU rows without overwriting existing data
            Map<UUID, String> existingById = new HashMap<>();
            Map<String, UUID> existingBySku = new HashMap<>();
            loadExistingConflicts(batch, existingById, existingBySku);

            List<SeedProduct> toInsert = new ArrayList<>(batch.size());
            int skipped = 0;
            int conflicted = 0;

            for (SeedProduct candidate : batch) {
                String skuForId = existingById.get(candidate.id());
                UUID idForSku = existingBySku.get(candidate.sku());

                if (skuForId != null && skuForId.equals(candidate.sku())) {
                    skipped++;
                } else if (skuForId != null || idForSku != null) {
                    conflicted++;
                    log.warn(
                            "Skipping conflicting seed product id={} sku={} (existingSkuForId={}, existingIdForSku={})",
                            candidate.id(), candidate.sku(), skuForId, idForSku
                    );
                } else {
                    toInsert.add(candidate);
                }
            }

            if (toInsert.isEmpty()) {
                return new BatchOutcome(0, skipped, conflicted, 0);
            }

            int[] productCounts = jdbcTemplate.batchUpdate(SQL_INSERT_PRODUCT, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    SeedProduct p = toInsert.get(i);
                    Timestamp ts = Timestamp.from(p.createdAt());
                    ps.setObject(1, p.id());
                    ps.setString(2, p.sku());
                    ps.setString(3, p.name());
                    ps.setString(4, p.description());
                    ps.setLong(5, p.priceCents());
                    ps.setString(6, p.currency());
                    ps.setObject(7, p.categoryId());
                    ps.setTimestamp(8, ts);
                    ps.setTimestamp(9, ts);
                }

                @Override
                public int getBatchSize() {
                    return toInsert.size();
                }
            });

            List<SeedProduct> actuallyInserted = new ArrayList<>(toInsert.size());
            for (int i = 0; i < toInsert.size(); i++) {
                if (productCounts[i] != 0) {
                    actuallyInserted.add(toInsert.get(i));
                }
            }

            int outboxInserted = 0;
            if (!actuallyInserted.isEmpty()) {
                List<String> payloads = new ArrayList<>(actuallyInserted.size());
                for (SeedProduct p : actuallyInserted) {
                    payloads.add(generator.serializeProductCreatedEvent(p));
                }

                int[] outboxCounts = jdbcTemplate.batchUpdate(SQL_INSERT_OUTBOX, new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        SeedProduct p = actuallyInserted.get(i);
                        ps.setObject(1, p.eventId());
                        ps.setString(2, CatalogEventContract.AGGREGATE_TYPE_PRODUCT);
                        ps.setObject(3, p.id());
                        ps.setString(4, CatalogEventContract.EVENT_PRODUCT_CREATED);
                        ps.setString(5, payloads.get(i));
                        ps.setTimestamp(6, Timestamp.from(p.createdAt()));
                    }

                    @Override
                    public int getBatchSize() {
                        return actuallyInserted.size();
                    }
                });
                outboxInserted = sumAffected(outboxCounts);
            }

            return new BatchOutcome(actuallyInserted.size(), skipped, conflicted, outboxInserted);
        });
        return outcome != null ? outcome : new BatchOutcome(0, 0, 0, 0);
    }

    private void loadExistingConflicts(
            List<SeedProduct> batch,
            Map<UUID, String> existingById,
            Map<String, UUID> existingBySku
    ) {
        UUID[] ids = batch.stream().map(SeedProduct::id).toArray(UUID[]::new);
        String[] skus = batch.stream().map(SeedProduct::sku).toArray(String[]::new);

        jdbcTemplate.query(
                con -> {
                    PreparedStatement ps = con.prepareStatement(
                            "SELECT id, sku FROM product WHERE id = ANY(?) OR sku = ANY(?)"
                    );
                    ps.setArray(1, con.createArrayOf("uuid", ids));
                    ps.setArray(2, con.createArrayOf("varchar", skus));
                    return ps;
                },
                rs -> {
                    UUID id = rs.getObject("id", UUID.class);
                    String sku = rs.getString("sku");
                    existingById.put(id, sku);
                    existingBySku.put(sku, id);
                }
        );
    }

    private int sumAffected(int[] counts) {
        int total = 0;
        for (int count : counts) {
            if (count > 0) {
                total += count;
            }
        }
        return total;
    }

    private record BatchOutcome(
            int productsInserted,
            int productsSkipped,
            int productsConflicted,
            int outboxEventsInserted
    ) {
    }
}
