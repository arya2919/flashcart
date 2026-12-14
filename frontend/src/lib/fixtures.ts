/**
 * Identifies internal engineering simulation/benchmark fixtures so ordinary customer browsing
 * on the Storefront (/) stays clean without deleting any backend records.
 */
const FIXTURE_SKU_PREFIXES = ['DEMO-', 'BENCH-', 'K8S-DRILL-'];
const FIXTURE_CATEGORY_NAMES = new Set(['Demo Console Fixtures', 'Kubernetes Demo']);

export function isEngineeringFixtureSku(sku?: string | null): boolean {
  if (!sku) return false;
  const upper = sku.toUpperCase();
  return FIXTURE_SKU_PREFIXES.some((prefix) => upper.startsWith(prefix));
}

export function isEngineeringFixtureCategory(name?: string | null): boolean {
  if (!name) return false;
  return FIXTURE_CATEGORY_NAMES.has(name.trim());
}
