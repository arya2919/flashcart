# Phase 2 — Search REST API (`p2-search-api`)

> **Status:** Completed — focused tests and affected-module verification (`./mvnw -pl search-service -am verify`) pass.  
> **Depends On:** [p2-search-design.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p2-search-design.md) and [p2-search-consumer.md](file:///Users/arya/Desktop/FlashKart/docs/plans/p2-search-consumer.md) (Completed).  
> **Scope:** Read-only `GET /search` endpoint on `search-service` (port `8082`) querying Elasticsearch `8.17.4` through the `products` alias, parameter validation, highlight snippets, catalog-compatible pagination envelope, query metrics, `docs/search-queries.md`, and unit + Elasticsearch Testcontainers integration tests.

---

## Why This Design

Storefront search has fundamentally different query needs than `catalog-service`'s CRUD API:

1. **Relevance vs. Exact Filtering (`must` vs. `filter`):** Full-text matching (`multi_match` on boosted `name^3` and `description` with `fuzziness: "AUTO"`) runs in `bool.must` to compute BM25 relevance scores, whereas exact constraints (`status: ACTIVE`, `categoryId`, `currency`, `priceCents` range) run in `bool.filter` so they never distort relevance scores and benefit from Elasticsearch's cached bitset filter cache.
2. **Currency-Safe Numeric Queries:** `priceCents` is stored in integer minor units of each product's `currency`. Requiring `currency` whenever `minPrice`, `maxPrice`, or price sorting is requested prevents invalid cross-currency comparisons (e.g., comparing `1000` JPY to `1000` USD).
3. **Bounded Pagination Depth & Deterministic Tie-Breaking:** Capping `size <= 100` and `(page + 1) * size <= 10_000` protects Elasticsearch heap/CPU against deep-offset scraping (`index.max_result_window`), while appending `id:asc` as the final sort tie-breaker prevents documents with identical scores or prices from jumping between pages.
4. **Alias Isolation:** Querying exclusively through the `products` alias keeps the search API decoupled from physical index versions (`products_v1`, `products_v2`, ...).

---

## 1. HTTP API Contract

### Endpoint
`GET /search`

| Query Param | Type | Default | Rules & Validation |
| :--- | :--- | :--- | :--- |
| `q` | `String` | *(empty)* | Optional. Trimmed; if blank, executes `match_all`. If non-blank, executes `multi_match` on `name^3`, `description` with `fuzziness: "AUTO"`. |
| `category` | `UUID` | *(none)* | Optional. Exact `term` filter on `categoryId`. Malformed UUID -> `400 Bad Request`. |
| `currency` | `String` | *(none)* | Optional unless price filtering/sorting is used. Trimmed & uppercased; must match `^[A-Z]{3}$`. Exact `term` filter on `currency`. |
| `minPrice` | `Long` | *(none)* | Optional integer minor units (`>= 0`). Requires `currency`. `range.gte` on `priceCents`. |
| `maxPrice` | `Long` | *(none)* | Optional integer minor units (`>= 0`). Requires `currency`. Must satisfy `minPrice <= maxPrice`. `range.lte` on `priceCents`. |
| `page` | `int` | `0` | Must be `>= 0`. |
| `size` | `int` | `20` | Must be `1..100` (capped at `100`). |
| `sort` | `String` | `relevance` | Allowed: `relevance`, `price_asc` (alias `price,asc`), `price_desc` (alias `price,desc`). Price sorting requires `currency`. |

**Pagination Depth Limit:** `(long) (page + 1) * size <= 10_000` (configurable via `flashcart.search.query.max-result-window`, default `10000`). Exceeding returns `400 Bad Request`.

### Response Envelope (Identical to `catalog-service`'s `PagedResponse<T>`)

```json
{
  "items": [
    {
      "id": "d1ce0ee7-855d-4e8d-b90a-d832e8ff1f41",
      "sku": "KBD-100",
      "name": "Mechanical Keyboard",
      "description": "Compact wireless mechanical keyboard with tactile switches",
      "priceCents": 12999,
      "currency": "USD",
      "categoryId": "7f3f4a6b-1111-4444-8888-222222222222",
      "status": "ACTIVE",
      "version": 1,
      "createdAt": "2026-12-10T16:45:00Z",
      "updatedAt": "2026-12-10T16:45:00Z",
      "score": 4.82,
      "highlights": {
        "name": ["Mechanical <em>Keyboard</em>"],
        "description": ["Compact wireless mechanical <em>keyboard</em> with tactile switches"]
      }
    }
  ],
  "page": 0,
  "size": 20,
  "totalElements": 1,
  "totalPages": 1,
  "hasNext": false,
  "hasPrevious": false
}
```

### Error Responses (RFC 7807 `ProblemDetail`, Consistent with `catalog-service`)
- `400 Bad Request` (`INVALID_PARAMETER`) — invalid `page`/`size`/depth, missing `currency` with `minPrice`/`maxPrice`/`price_asc`/`price_desc`, `minPrice > maxPrice`, negative price, invalid `currency` format, unsupported `sort`, malformed UUID/number.
- `503 Service Unavailable` (`SEARCH_UNAVAILABLE`) — Elasticsearch unreachable, timed out, or returned `5xx`.

---

## 2. Elasticsearch Query Construction

- **Target:** `properties.index().alias()` (`products`).
- **Scoring Clause (`bool.must`):**
  - Non-blank `q`: `multi_match` with `fields: ["name^3", "description"]`, `type: "best_fields"`, `fuzziness: "AUTO"`, `prefix_length: 1`.
  - Blank `q`: `match_all`.
- **Filter Clauses (`bool.filter` — non-scoring, cached):**
  - Always: `{ "term": { "status": "ACTIVE" } }`
  - If `category != null`: `{ "term": { "categoryId": "<uuid>" } }`
  - If `currency != null`: `{ "term": { "currency": "<ISO-4217>" } }`
  - If `minPrice != null || maxPrice != null`: `{ "range": { "priceCents": { "gte": ..., "lte": ... } } }`
- **Sorting (Deterministic Tie-Breaking):**
  - `relevance` (with `q`): `_score:desc`, `id:asc`
  - `relevance` (empty `q`): `createdAt:desc`, `id:asc`
  - `price_asc`: `priceCents:asc`, `_score:desc`, `id:asc`
  - `price_desc`: `priceCents:desc`, `_score:desc`, `id:asc`
- **Highlighting (when `q` is non-blank):**
  - Fields: `name` and `description`, `pre_tags: ["<em>"]`, `post_tags: ["</em>"]`, `fragment_size: 150`, `number_of_fragments: 2`.
- **Total Hits:** `track_total_hits: true` so `totalElements`, `totalPages`, and `hasNext` remain accurate.

---

## 3. File List

### Modified Files
1. `search-service/src/main/java/com/flashcart/search/config/SearchProperties.java` — add `Query` nested record (`maxPageSize=100`, `defaultPageSize=20`, `maxResultWindow=10000`, `nameBoost=3.0f`, `highlightFragmentSize=150`, `highlightMaxFragments=2`).
2. `search-service/src/main/resources/application.yml` — add `flashcart.search.query.*` defaults.

### New Main Source Files (`search-service/src/main/java/com/flashcart/search/...`)
3. `api/dto/PagedResponse.java` — catalog-compatible pagination envelope (`items`, `page`, `size`, `totalElements`, `totalPages`, `hasNext`, `hasPrevious`).
4. `api/dto/SearchProductItem.java` — Java `record` for product hit + `score` + `highlights`.
5. `api/dto/SearchSort.java` — enum (`RELEVANCE`, `PRICE_ASC`, `PRICE_DESC`) with strict parser.
6. `api/dto/SearchRequest.java` — validated internal query parameters record.
7. `api/error/SearchException.java` — typed HTTP status + error code exception.
8. `api/error/SearchExceptionHandler.java` — `@RestControllerAdvice` returning RFC 7807 `ProblemDetail` (matching `catalog-service`).
9. `api/controller/SearchController.java` — read-only `GET /search` controller (constructor injection only).
10. `service/ProductSearchService.java` — validates parameters, builds and executes the Elasticsearch query against the `products` alias, maps hits + highlights + `PagedResponse`, records query metrics.
11. `metrics/SearchQueryMetrics.java` — Micrometer `search.query.duration` timer and `search.query.requests` counter exposed at `/actuator/prometheus`.

### New Documentation
12. `docs/search-queries.md` — explains a complete generated Elasticsearch `POST /products/_search` query **line by line** (scoring vs. filter context, `name^3` boosting, `fuzziness: "AUTO"`, mandatory `ACTIVE` filter, currency-scoped `priceCents` range, deterministic sorting, highlighting, and pagination window).

### New Test Files (`search-service/src/test/java/com/flashcart/search/...`)
13. `service/ProductSearchServiceTest.java` — focused unit tests for parameter validation (`currency` required for `minPrice`/`maxPrice`/`price_asc`/`price_desc`, `minPrice > maxPrice`, negative prices, `size > 100`, `page < 0`, pagination depth > `10_000`, invalid `currency`/`sort`, pagination math).
14. `SearchApiIntegrationTest.java` — Elasticsearch `8.17.4` Testcontainers integration tests (reusing `SearchTestContainers`) covering:
    - Relevance ranking (`name^3` boost outranks `description`-only match)
    - Typo tolerance (`fuzziness: "AUTO"`, e.g. `keybord` -> `Keyboard`) & highlight snippets (`<em>`)
    - Empty query (`match_all` returns all `ACTIVE` products)
    - Category, currency, and `minPrice`/`maxPrice` filters
    - Relevance default sort and `price_asc`/`price_desc` with deterministic `id:asc` tie-breaking
    - Pagination slices (`page`, `size`, `totalElements`, `totalPages`, `hasNext`, `hasPrevious`)
    - Inactive-product exclusion (`status: INACTIVE` never returned)
    - Parameter validation (`400 Bad Request` cases) and empty results (`items: []`, `totalElements: 0`)
    - Querying through the `products` alias & `/actuator/prometheus` exposing `search_query_duration_seconds`

---

## 4. Verification Plan (Progressive Testing Policy)

1. **During implementation:** Compile `search-service` and run focused unit + API tests (`./mvnw -pl search-service test -Dtest=ProductSearchServiceTest,SearchApiIntegrationTest`).
2. **At checkpoint completion:** Run affected-module verification (`./mvnw -pl search-service -am verify`).
3. **No `common` or parent `pom.xml` changes** are planned, so full-reactor `./mvnw verify` is not required for this checkpoint under the progressive testing policy.
