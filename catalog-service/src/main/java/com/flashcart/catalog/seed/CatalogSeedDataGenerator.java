package com.flashcart.catalog.seed;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashcart.common.event.EventEnvelope;
import com.flashcart.common.event.catalog.CatalogEventContract;
import com.flashcart.common.event.catalog.ProductEventPayload;
import com.flashcart.common.event.catalog.ProductSnapshot;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;

@Component
public class CatalogSeedDataGenerator {

    private static final long RANDOM_SEED = 20260101L;
    private static final Instant BASE_TIMESTAMP = Instant.parse("2026-01-01T00:00:00Z");

    private static final String[] ROOT_CATEGORIES = {
            "Electronics", "Computers", "Audio", "Smart Home", "Gaming",
            "Home & Kitchen", "Fitness", "Books", "Apparel", "Office"
    };

    private static final String[][] SUB_CATEGORIES = {
            {"Smartphones", "Tablets", "Cameras", "Wearables"},
            {"Laptops", "Desktops", "Monitors", "Storage"},
            {"Headphones", "Speakers", "Microphones", "Turntables"},
            {"Smart Lighting", "Thermostats", "Security Cameras", "Smart Plugs"},
            {"Consoles", "Controllers", "Gaming Keyboards", "VR Headsets"},
            {"Coffee Makers", "Air Fryers", "Blenders", "Cookware"},
            {"Dumbbells", "Yoga Mats", "Treadmills", "Resistance Bands"},
            {"Distributed Systems", "Algorithms", "Cloud Architecture", "Databases"},
            {"Running Shoes", "Jackets", "Backpacks", "Watches"},
            {"Standing Desks", "Ergonomic Chairs", "Desk Lamps", "Docking Stations"}
    };

    private static final String[] BRANDS = {
            "Nova", "Apex", "Pulse", "Vertex", "Lumen",
            "Kinetix", "Stratos", "Aether", "Solis", "Vanguard"
    };

    private static final String[] ADJECTIVES = {
            "Pro", "Ultra", "Compact", "Wireless", "Studio",
            "Essential", "Precision", "Aero", "Prime", "Core"
    };

    private static final String[] CURRENCIES = {"USD", "EUR", "GBP", "INR"};

    private final ObjectMapper objectMapper;

    public CatalogSeedDataGenerator(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public List<SeedCategory> generateCategories(int targetCount) {
        List<SeedCategory> categories = new ArrayList<>(targetCount);
        List<UUID> rootIds = new ArrayList<>();

        int index = 0;
        for (int r = 0; r < ROOT_CATEGORIES.length && index < targetCount; r++, index++) {
            UUID rootId = deterministicUuid("flashcart:seed:category:" + index);
            rootIds.add(rootId);
            categories.add(new SeedCategory(rootId, ROOT_CATEGORIES[r], null));
        }

        for (int r = 0; r < SUB_CATEGORIES.length && index < targetCount; r++) {
            UUID parentId = rootIds.get(r);
            for (int c = 0; c < SUB_CATEGORIES[r].length && index < targetCount; c++, index++) {
                UUID childId = deterministicUuid("flashcart:seed:category:" + index);
                categories.add(new SeedCategory(childId, SUB_CATEGORIES[r][c], parentId));
            }
        }

        while (index < targetCount) {
            UUID parentId = rootIds.get(index % rootIds.size());
            UUID extraId = deterministicUuid("flashcart:seed:category:" + index);
            categories.add(new SeedCategory(extraId, "Collection-" + (index + 1), parentId));
            index++;
        }

        return categories;
    }

    public List<SeedProduct> generateProducts(int targetCount, List<SeedCategory> categories) {
        if (categories.isEmpty()) {
            throw new IllegalArgumentException("At least one category is required to generate products");
        }
        Random random = new Random(RANDOM_SEED);
        List<SeedProduct> products = new ArrayList<>(targetCount);

        for (int i = 1; i <= targetCount; i++) {
            SeedCategory category = categories.get((i - 1) % categories.size());
            UUID productId = deterministicUuid("flashcart:seed:product:" + i);
            UUID eventId = deterministicUuid("flashcart:seed:outbox:created:" + i);
            String sku = String.format("SEED-%05d", i);
            String brand = BRANDS[random.nextInt(BRANDS.length)];
            String adjective = ADJECTIVES[random.nextInt(ADJECTIVES.length)];
            String name = brand + " " + adjective + " " + category.name() + " M" + (100 + (i % 900));
            String description = "Deterministic seeded catalog item #" + i + " in " + category.name()
                    + " by " + brand + ".";
            long priceCents = 499L + random.nextInt(249_500);
            String currency = CURRENCIES[random.nextInt(CURRENCIES.length)];
            Instant createdAt = BASE_TIMESTAMP.plusSeconds(i);

            products.add(new SeedProduct(
                    productId,
                    eventId,
                    sku,
                    name,
                    description,
                    priceCents,
                    currency,
                    category.id(),
                    createdAt
            ));
        }
        return products;
    }

    public String serializeProductCreatedEvent(SeedProduct product) {
        ProductSnapshot snapshot = new ProductSnapshot(
                product.id(),
                product.sku(),
                product.name(),
                product.description(),
                product.priceCents(),
                product.currency(),
                product.categoryId(),
                "ACTIVE",
                0L,
                product.createdAt(),
                product.createdAt()
        );
        ProductEventPayload payload = new ProductEventPayload(
                CatalogEventContract.SCHEMA_VERSION_V1,
                product.id(),
                0L,
                snapshot
        );
        EventEnvelope<ProductEventPayload> envelope = new EventEnvelope<>(
                product.eventId(),
                CatalogEventContract.EVENT_PRODUCT_CREATED,
                CatalogEventContract.SOURCE_CATALOG_SERVICE,
                product.createdAt(),
                payload
        );
        try {
            return objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize seeded ProductCreated event for SKU " + product.sku(), ex);
        }
    }

    public static UUID deterministicUuid(String key) {
        return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));
    }

    public record SeedCategory(UUID id, String name, UUID parentId) {
    }

    public record SeedProduct(
            UUID id,
            UUID eventId,
            String sku,
            String name,
            String description,
            long priceCents,
            String currency,
            UUID categoryId,
            Instant createdAt
    ) {
    }
}
