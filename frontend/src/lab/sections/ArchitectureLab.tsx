import { ArchitectureDiagram } from '../components/ArchitectureDiagram';
import { LabSectionCard } from '../components/LabSectionCard';

export function ArchitectureLab() {
  return (
    <LabSectionCard
      number={1}
      title="System Architecture"
      subtitle="Interactive topology of all 7 Spring Boot microservices, 4 isolated datastores, Kafka KRaft, Traefik Ingress, and React SPA on Kubernetes."
      modes={['RECORDED']}
      problem="Monolithic e-commerce backends couple catalog browsing, high-contention inventory locks, and unreliable external payment gateways into one failure domain and one shared database."
      solution="FlashCart enforces strict database-per-service isolation (4 PostgreSQL databases with REVOKED cross-DB privileges, Redis, Elasticsearch, Kafka), routes all public traffic through a reactive Spring Cloud Gateway behind Traefik Ingress, and coordinates checkout asynchronously via an orchestrated Saga + transactional outbox."
      demoSlot={
        <div>
          <p style={{ marginTop: 0, fontSize: '0.88rem', color: 'var(--fc-text-muted)' }}>
            Click any component below to inspect its port, owned datastore, communication links,
            resilience patterns, and source file:
          </p>
          <ArchitectureDiagram />
        </div>
      }
      resultsSlot={
        <ul style={{ margin: 0, paddingLeft: '1.25rem', fontSize: '0.9rem' }}>
          <li>
            <strong>12/12 pods `1/1 Running`</strong> on <code>kind-flashcart-local</code> (`499m`
            CPU / `4%`, `4,859Mi` RAM / `61%` inside Docker Desktop&apos;s `7.75 GiB` VM).
          </li>
          <li>
            <strong>Zero cross-service DB access:</strong> Verified via non-superuser PostgreSQL
            roles (`catalog_user`, `inventory_user`, `order_user`, `payment_user`) and read-only
            cross-service audit (`8/8` rules PASS).
          </li>
          <li>
            <strong>Internal isolation enforced:</strong> `inventory-service`, `payment-service`,
            admin `/timeline`, and `api-gateway` port `9091` metrics are unreachable from public
            Ingress (`HTTP 403`/`404`).
          </li>
        </ul>
      }
      codeTitle="Gateway Route & Internal Isolation Definition"
      codePath="api-gateway/src/main/java/com/flashcart/gateway/config/GatewayRoutesConfig.java"
      codeSnippet={`// Only public catalog, search, cart, and order routes are exposed.
// inventory-service (8084), payment-service (8086), and admin endpoints are blocked.
.route("orders-create", r -> r.method(HttpMethod.POST).and().path("/api/orders")
    .filters(f -> f.filter(rateLimiter.forRoute("orders-create", rl.orderCreate()))
        .rewritePath("/api/orders(?<segment>/?.*)", "/orders\${segment}"))
    .uri(services.orderUrl()))`}
      testEvidence="Verified across deploy/k8s/scripts/verify-k8s.sh (all 12 pods Ready, internal routes 403/404, E2E Confirmed + SSE) and GatewayRoutesIntegrationTest."
      tradeoffs="Database-per-service eliminates shared-DB coupling and allows independent scaling, at the cost of eventual consistency across services—requiring Sagas, transactional outboxes, and idempotent consumers instead of single-DB ACID transactions."
    />
  );
}
