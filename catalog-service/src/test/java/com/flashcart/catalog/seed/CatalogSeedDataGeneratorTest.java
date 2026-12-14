package com.flashcart.catalog.seed;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flashcart.catalog.seed.CatalogSeedDataGenerator.SeedCategory;
import com.flashcart.catalog.seed.CatalogSeedDataGenerator.SeedProduct;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class CatalogSeedDataGeneratorTest {

    private static final Pattern SKU_PATTERN = Pattern.compile("^[A-Z0-9][A-Z0-9_-]{1,63}$");
    private static final Set<String> SUPPORTED_CURRENCIES = Set.of("USD", "EUR", "GBP", "INR");

    private ObjectMapper objectMapper;
    private CatalogSeedDataGenerator generator;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        generator = new CatalogSeedDataGenerator(objectMapper);
    }

    @Test
    void generatesDeterministic50CategoriesAnd10000ValidProducts() {
        List<SeedCategory> cats1 = generator.generateCategories(50);
        List<SeedCategory> cats2 = generator.generateCategories(50);
        assertThat(cats1).hasSize(50).isEqualTo(cats2);

        Set<UUID> categoryIds = cats1.stream().map(SeedCategory::id).collect(Collectors.toSet());
        assertThat(categoryIds).hasSize(50);
        assertThat(cats1.stream().filter(c -> c.parentId() == null).count()).isEqualTo(10);
        assertThat(cats1).allSatisfy(c -> {
            assertThat(c.name()).isNotBlank();
            if (c.parentId() != null) {
                assertThat(categoryIds).contains(c.parentId());
                assertThat(c.parentId()).isNotEqualTo(c.id());
            }
        });

        List<SeedProduct> prods1 = generator.generateProducts(10_000, cats1);
        List<SeedProduct> prods2 = generator.generateProducts(10_000, cats2);
        assertThat(prods1).hasSize(10_000).isEqualTo(prods2);

        assertThat(prods1.stream().map(SeedProduct::id).distinct().count()).isEqualTo(10_000);
        assertThat(prods1.stream().map(SeedProduct::eventId).distinct().count()).isEqualTo(10_000);
        assertThat(prods1.stream().map(SeedProduct::sku).distinct().count()).isEqualTo(10_000);
        assertThat(prods1.stream().map(SeedProduct::categoryId).collect(Collectors.toSet()))
                .containsExactlyInAnyOrderElementsOf(categoryIds);

        assertThat(prods1).allSatisfy(p -> {
            assertThat(SKU_PATTERN.matcher(p.sku()).matches()).isTrue();
            assertThat(p.name()).isNotBlank();
            assertThat(p.priceCents()).isGreaterThanOrEqualTo(0L);
            assertThat(SUPPORTED_CURRENCIES).contains(p.currency());
        });
    }

    @Test
    void serializesValidProductCreatedEnvelopeContract() throws Exception {
        List<SeedCategory> categories = generator.generateCategories(50);
        SeedProduct product = generator.generateProducts(1, categories).getFirst();

        String json = generator.serializeProductCreatedEvent(product);
        EventEnvelope<ProductEventPayload> envelope = objectMapper.readValue(json, new TypeReference<>() {});

        assertThat(envelope.eventId()).isEqualTo(product.eventId());
        assertThat(envelope.eventType()).isEqualTo(CatalogEventContract.EVENT_PRODUCT_CREATED);
        assertThat(envelope.source()).isEqualTo(CatalogEventContract.SOURCE_CATALOG_SERVICE);
        assertThat(envelope.occurredAt()).isEqualTo(product.createdAt());
        assertThat(envelope.payload().schemaVersion()).isEqualTo(CatalogEventContract.SCHEMA_VERSION_V1);
        assertThat(envelope.payload().aggregateId()).isEqualTo(product.id());
        assertThat(envelope.payload().aggregateVersion()).isZero();
        assertThat(envelope.payload().product().sku()).isEqualTo("SEED-00001");
        assertThat(envelope.payload().product().status()).isEqualTo("ACTIVE");
        assertThat(envelope.payload().product().version()).isZero();
    }
}
