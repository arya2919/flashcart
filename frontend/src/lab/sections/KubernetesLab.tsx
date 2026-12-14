import { EvidenceBadge } from '../components/EvidenceBadge';
import { LabSectionCard } from '../components/LabSectionCard';
import styles from './LabWidgets.module.css';

export function KubernetesLab() {
  return (
    <LabSectionCard
      number={9}
      title="Kubernetes, Self-Healing Drills & Observability"
      subtitle="Hardened arm64 containers, Kustomize overlays (local/scaling/aws), 4 executed self-healing drills, Grafana dashboards, and OpenTelemetry tracing."
      modes={['RECORDED']}
      problem="Containerized microservices fail unpredictably—pods die mid-request, downstream services restart, bad images ship, and traffic spikes saturate single replicas."
      solution="All 8 images (7 Spring Boot + 1 nginx-unprivileged frontend) run non-root with readOnlyRootFilesystem, decoupled liveness/readiness/startup probes, preStop sleep 5 graceful shutdown, HikariCP max-pool-size=5, Traefik v3 Ingress, Metrics Server v0.7.2, and bounded HPAs—backed by 5 auto-provisioned Grafana dashboards and OTLP Jaeger tracing across outbox/Kafka boundaries."
      demoSlot={
        <div>
          <div style={{ marginBottom: '0.45rem' }}>
            <EvidenceBadge mode="RECORDED" />{' '}
            <strong>4 Executed Self-Healing Drills on kind-flashcart-local (2026-12-14 · docs/k8s-drills.md)</strong>
          </div>
          <div className={styles.tableWrap}>
            <table className={styles.table}>
              <thead>
                <tr>
                  <th>Drill</th>
                  <th>Injected Fault / Load</th>
                  <th>Availability &amp; Recovery</th>
                  <th>Invariant Outcome</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td><strong>1. Pod Deletion</strong></td>
                  <td>Deleted 1 of 2 <code>order-service</code> pods mid-load</td>
                  <td><strong>20/20 HTTP 202</strong> · Ready in <strong>41s</strong></td>
                  <td className={styles.statusPass}>20/20 Confirmed (0 lost)</td>
                </tr>
                <tr>
                  <td><strong>2. Participant Outage</strong></td>
                  <td>Scaled <code>inventory-service</code> to <code>0</code>, submitted 5 orders</td>
                  <td><strong>5/5 HTTP 202</strong> · Restored in <strong>37s</strong></td>
                  <td className={styles.statusPass}>5/5 Confirmed · 8/8 Audit PASS</td>
                </tr>
                <tr>
                  <td><strong>3. Bad Image Rollout</strong></td>
                  <td>Applied invalid tag (<code>maxUnavailable=0, maxSurge=1</code>)</td>
                  <td>Surge pod <code>ErrImageNeverPull</code> · <strong>20/20 HTTP 200</strong></td>
                  <td className={styles.statusPass}>0s rollback via rollout undo</td>
                </tr>
                <tr>
                  <td><strong>4. HPA Autoscaling</strong></td>
                  <td>30 VUs k6 burst (7,064 reqs @ 93.85 req/s)</td>
                  <td>CPU <code>8% -&gt; 500%</code> · Scaled <strong>1 -&gt; 3</strong> (45s)</td>
                  <td className={styles.statusPass}>Scaled 3 -&gt; 1 (+180s cooldown)</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      }
      resultsSlot={
        <div>
          <ul style={{ margin: 0, paddingLeft: '1.25rem', fontSize: '0.9rem' }}>
            <li>
              <strong>Observability Stack (`make up-obs`):</strong> 5 auto-provisioned Grafana
              dashboards (Overview, Orders/Saga, Cache/Inventory, Kafka/Outbox, Resilience) in{' '}
              <code>infra/grafana/dashboards/01..05</code>.
            </li>
            <li>
              <strong>Distributed Tracing (Phase 11.2):</strong> Verified live{' '}
              <strong>21-span W3C trace</strong> (<code>fdbd11c02be32df8b774488a9b34d9c3</code>)
              propagating end-to-end across <code>api-gateway</code>, <code>order-service</code>,
              PostgreSQL <code>outbox_event.traceparent</code>, Kafka, <code>inventory-service</code>,
              and <code>payment-service</code>.
            </li>
            <li>
              <strong>Cluster Footprint:</strong> <code>12/12</code> pods Running (`frontend` uses{' '}
              <code>1m</code> CPU / <code>8Mi</code> RAM; full node `297m` CPU / `4,911Mi` RAM).
            </li>
          </ul>
        </div>
      }
      codeTitle="Hardened Pod Security, Probes & Graceful Shutdown"
      codePath="deploy/k8s/base/order-service.yaml"
      codeSnippet={`terminationGracePeriodSeconds: 35
securityContext: { runAsNonRoot: true, runAsUser: 10001, seccompProfile: { type: RuntimeDefault } }
lifecycle:
  preStop: { exec: { command: ["sh", "-c", "sleep 5"] } }
readinessProbe: { httpGet: { path: /actuator/health/readiness, port: 8085 } }
livenessProbe:  { httpGet: { path: /actuator/health/liveness,  port: 8085 } }`}
      testEvidence="deploy/k8s/scripts/verify-k8s.sh, docs/k8s-drills.md, OutboxTracePropagationTest, TracingPropagationAndIsolationTest."
      tradeoffs="Using Kustomize overlays (local/scaling/aws) keeps app manifests cloud-agnostic while swapping local StatefulSets for Amazon RDS, ElastiCache, MSK, and OpenSearch on EKS. NetworkPolicy is defined in base/ and enforced on EKS (kindnet does not enforce locally)."
    />
  );
}
