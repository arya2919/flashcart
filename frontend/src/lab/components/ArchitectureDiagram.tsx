import { useState } from 'react';
import { ARCHITECTURE_NODES } from '../data/verifiedEvidence';
import styles from './ArchitectureDiagram.module.css';

export function ArchitectureDiagram() {
  const [selectedId, setSelectedId] = useState<string>('order-service');
  const selected =
    ARCHITECTURE_NODES.find((n) => n.id === selectedId) ?? ARCHITECTURE_NODES[0]!;

  const edgeNodes = ARCHITECTURE_NODES.filter((n) => n.layer === 'edge');
  const serviceNodes = ARCHITECTURE_NODES.filter((n) => n.layer === 'service');
  const dataNodes = ARCHITECTURE_NODES.filter((n) => n.layer === 'data');

  const renderTier = (label: string, nodes: typeof ARCHITECTURE_NODES) => (
    <>
      <div className={styles.tierLabel}>{label}</div>
      <div className={styles.nodeRow}>
        {nodes.map((node) => (
          <button
            key={node.id}
            type="button"
            className={`${styles.nodeBtn} ${node.id === selected.id ? styles.nodeSelected : ''}`}
            aria-pressed={node.id === selected.id}
            onClick={() => setSelectedId(node.id)}
          >
            <span className={styles.nodeName}>{node.name}</span>
            <span className={styles.nodePort}>{node.port}</span>
          </button>
        ))}
      </div>
    </>
  );

  return (
    <div className={styles.wrap}>
      <div className={styles.canvas} role="region" aria-label="Interactive FlashCart topology">
        {renderTier('Edge & Kubernetes Ingress (kind-flashcart-local / EKS)', edgeNodes)}
        {renderTier('Microservices (Java 21 · Spring Boot 3.5 · arm64)', serviceNodes)}
        {renderTier('Isolated Datastores & Event Backbone (StatefulSets + PVCs)', dataNodes)}
      </div>

      <aside className={styles.inspector} aria-live="polite" aria-label="Selected component details">
        <h3 className={styles.inspectorTitle}>{selected.name}</h3>
        <p className={styles.kv}>
          <strong>Port / Exposure:</strong> {selected.port}
        </p>
        <p className={styles.kv}>
          <strong>Owned Datastore:</strong> {selected.datastore}
        </p>
        <p className={styles.kv}>
          <strong>Stack:</strong> {selected.tech}
        </p>
        <p className={styles.kv}>
          <strong>Responsibility:</strong> {selected.responsibility}
        </p>
        <p className={styles.kv}>
          <strong>Communicates With:</strong> {selected.communicatesWith.join(', ')}
        </p>
        <div>
          <strong style={{ fontSize: '0.85rem' }}>Key Patterns:</strong>
          <div className={styles.pillList}>
            {selected.keyPatterns.map((p) => (
              <span key={p} className={styles.pill}>
                {p}
              </span>
            ))}
          </div>
        </div>
        <p className={styles.kv}>
          <strong>Source:</strong> <code>{selected.sourcePath}</code>
        </p>
      </aside>
    </div>
  );
}
