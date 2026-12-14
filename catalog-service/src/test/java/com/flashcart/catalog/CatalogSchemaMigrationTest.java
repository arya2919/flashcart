package com.flashcart.catalog;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.output.MigrateResult;
import org.junit.jupiter.api.Test;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Testcontainers
class CatalogSchemaMigrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.16-alpine");

    private final JdbcTemplate jdbcTemplate;
    private final Flyway flyway;

    @Autowired
    CatalogSchemaMigrationTest(JdbcTemplate jdbcTemplate, Flyway flyway) {
        this.jdbcTemplate = jdbcTemplate;
        this.flyway = flyway;
    }

    @Test
    void flywayAppliesV1AndRerunExecutesZeroAdditionalMigrations() {
        Integer appliedCount = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM flyway_schema_history WHERE version = '1' AND success = true",
                Integer.class
        );
        assertThat(appliedCount).isEqualTo(1);

        MigrateResult rerun = flyway.migrate();
        assertThat(rerun.success).isTrue();
        assertThat(rerun.migrationsExecuted).isZero();
    }

    @Test
    void tablesIndexesAndPartialOutboxIndexExist() {
        List<String> tables = jdbcTemplate.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name IN ('category', 'product', 'outbox_event') ORDER BY table_name",
                String.class
        );
        assertThat(tables).containsExactly("category", "outbox_event", "product");

        List<String> indexes = jdbcTemplate.queryForList(
                "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' AND indexname IN ('uq_category_parent_name', 'uq_product_sku', 'idx_product_category_created', 'idx_product_status_created', 'idx_outbox_event_unpublished') ORDER BY indexname",
                String.class
        );
        assertThat(indexes).containsExactly(
                "idx_outbox_event_unpublished",
                "idx_product_category_created",
                "idx_product_status_created",
                "uq_category_parent_name",
                "uq_product_sku"
        );

        String partialIndexDef = jdbcTemplate.queryForObject(
                "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'idx_outbox_event_unpublished'",
                String.class
        );
        assertThat(partialIndexDef)
                .contains("(created_at, id)")
                .contains("WHERE (published_at IS NULL)");
    }

    @Test
    void validInsertsAndJsonbOutboxPayloadSucceed() {
        UUID rootId = UUID.randomUUID();
        UUID childId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        jdbcTemplate.update("INSERT INTO category (id, name, parent_id) VALUES (?, ?, NULL)", rootId, "Electronics");
        jdbcTemplate.update("INSERT INTO category (id, name, parent_id) VALUES (?, ?, ?)", childId, "Laptops", rootId);
        jdbcTemplate.update(
                "INSERT INTO product (id, sku, name, description, price_cents, currency, category_id, status, version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                productId, "LAPTOP-M4-PRO", "MacBook Pro M4", "16GB RAM", 199900L, "USD", childId, "ACTIVE", 0L
        );
        jdbcTemplate.update(
                "INSERT INTO outbox_event (id, aggregate_type, aggregate_id, event_type, payload) VALUES (?, ?, ?, ?, ?::jsonb)",
                eventId, "Product", productId, "ProductChanged",
                "{\"schemaVersion\":1,\"aggregateVersion\":0,\"changeType\":\"CREATED\",\"sku\":\"LAPTOP-M4-PRO\"}"
        );

        String skuFromJson = jdbcTemplate.queryForObject(
                "SELECT payload->>'sku' FROM outbox_event WHERE id = ? AND published_at IS NULL",
                String.class, eventId
        );
        assertThat(skuFromJson).isEqualTo("LAPTOP-M4-PRO");
    }

    @Test
    void categoryConstraintsEnforceUniquenessBlankSelfRefAndRestrictedDelete() {
        UUID rootId = UUID.randomUUID();
        UUID childId = UUID.randomUUID();
        jdbcTemplate.update("INSERT INTO category (id, name, parent_id) VALUES (?, ?, NULL)", rootId, "Books");
        jdbcTemplate.update("INSERT INTO category (id, name, parent_id) VALUES (?, ?, ?)", childId, "SciFi", rootId);

        // Duplicate root category name (UNIQUE NULLS NOT DISTINCT)
        assertConstraintViolation(
                () -> jdbcTemplate.update("INSERT INTO category (name, parent_id) VALUES ('Books', NULL)"),
                "23505", "uq_category_parent_name"
        );

        // Duplicate sibling category name
        assertConstraintViolation(
                () -> jdbcTemplate.update("INSERT INTO category (name, parent_id) VALUES ('SciFi', ?)", rootId),
                "23505", "uq_category_parent_name"
        );

        // Blank category name
        assertConstraintViolation(
                () -> jdbcTemplate.update("INSERT INTO category (name, parent_id) VALUES ('   ', NULL)"),
                "23514", "chk_category_name_not_blank"
        );

        // Direct self-reference
        UUID selfId = UUID.randomUUID();
        assertConstraintViolation(
                () -> jdbcTemplate.update("INSERT INTO category (id, name, parent_id) VALUES (?, 'Loop', ?)", selfId, selfId),
                "23514", "chk_category_no_self_ref"
        );

        // ON DELETE RESTRICT when category has children
        assertConstraintViolation(
                () -> jdbcTemplate.update("DELETE FROM category WHERE id = ?", rootId),
                "23503", "fk_category_parent"
        );
    }

    @Test
    void productConstraintsEnforceSkuPriceCurrencyStatusVersionFkAndRestrictedDelete() {
        UUID catId = UUID.randomUUID();
        jdbcTemplate.update("INSERT INTO category (id, name, parent_id) VALUES (?, ?, NULL)", catId, "Audio");
        jdbcTemplate.update(
                "INSERT INTO product (sku, name, price_cents, currency, category_id) VALUES ('HEAD-01', 'Headphones', 4999, 'USD', ?)",
                catId
        );

        // Duplicate SKU
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO product (sku, name, price_cents, currency, category_id) VALUES ('HEAD-01', 'Dup', 100, 'USD', ?)",
                        catId
                ),
                "23505", "uq_product_sku"
        );

        // Malformed SKU (lowercase)
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO product (sku, name, price_cents, currency, category_id) VALUES ('head-02', 'Lower', 100, 'USD', ?)",
                        catId
                ),
                "23514", "chk_product_sku_format"
        );

        // Blank product name
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO product (sku, name, price_cents, currency, category_id) VALUES ('HEAD-03', '   ', 100, 'USD', ?)",
                        catId
                ),
                "23514", "chk_product_name_not_blank"
        );

        // Negative price
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO product (sku, name, price_cents, currency, category_id) VALUES ('HEAD-04', 'Neg', -1, 'USD', ?)",
                        catId
                ),
                "23514", "chk_product_price_non_negative"
        );

        // Unsupported currency
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO product (sku, name, price_cents, currency, category_id) VALUES ('HEAD-05', 'Cur', 100, 'JPY', ?)",
                        catId
                ),
                "23514", "chk_product_currency_supported"
        );

        // Invalid status
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO product (sku, name, price_cents, currency, category_id, status) VALUES ('HEAD-06', 'Stat', 100, 'USD', ?, 'DELETED')",
                        catId
                ),
                "23514", "chk_product_status_valid"
        );

        // Negative version
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO product (sku, name, price_cents, currency, category_id, version) VALUES ('HEAD-07', 'Ver', 100, 'USD', ?, -1)",
                        catId
                ),
                "23514", "chk_product_version_non_negative"
        );

        // Invalid category FK
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO product (sku, name, price_cents, currency, category_id) VALUES ('HEAD-08', 'NoCat', 100, 'USD', ?)",
                        UUID.randomUUID()
                ),
                "23503", "fk_product_category"
        );

        // ON DELETE RESTRICT when category has products
        assertConstraintViolation(
                () -> jdbcTemplate.update("DELETE FROM category WHERE id = ?", catId),
                "23503", "fk_product_category"
        );
    }

    @Test
    void outboxConstraintsEnforceNonBlankFieldsAndJsonObjectPayload() {
        UUID aggId = UUID.randomUUID();

        // Blank aggregate_type
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO outbox_event (aggregate_type, aggregate_id, event_type, payload) VALUES ('  ', ?, 'ProductChanged', '{}'::jsonb)",
                        aggId
                ),
                "23514", "chk_outbox_aggregate_type_not_blank"
        );

        // Blank event_type
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO outbox_event (aggregate_type, aggregate_id, event_type, payload) VALUES ('Product', ?, ' ', '{}'::jsonb)",
                        aggId
                ),
                "23514", "chk_outbox_event_type_not_blank"
        );

        // Non-object JSONB payload (array)
        assertConstraintViolation(
                () -> jdbcTemplate.update(
                        "INSERT INTO outbox_event (aggregate_type, aggregate_id, event_type, payload) VALUES ('Product', ?, 'ProductChanged', '[]'::jsonb)",
                        aggId
                ),
                "23514", "chk_outbox_payload_object"
        );
    }

    private void assertConstraintViolation(Runnable action, String expectedSqlState, String expectedConstraint) {
        assertThatThrownBy(action::run)
                .isInstanceOf(DataAccessException.class)
                .satisfies(ex -> {
                    PSQLException psqlEx = findPSQLException(ex);
                    assertThat((Throwable) psqlEx).as("Expected PSQLException cause").isNotNull();
                    assertThat(psqlEx.getSQLState()).isEqualTo(expectedSqlState);
                    ServerErrorMessage serverError = psqlEx.getServerErrorMessage();
                    assertThat(serverError).isNotNull();
                    assertThat(serverError.getConstraint()).isEqualTo(expectedConstraint);
                });
    }

    private PSQLException findPSQLException(Throwable ex) {
        Throwable current = ex;
        while (current != null) {
            if (current instanceof PSQLException psql) {
                return psql;
            }
            current = current.getCause();
        }
        return null;
    }
}
