import type { ConsoleConfig } from './config.js';

export interface ServiceHealth {
  name: string;
  portLabel: string;
  status: 'UP' | 'DOWN' | 'DEGRADED';
  latencyMs: number;
  detail?: string;
}

export interface ToolLinkStatus {
  name: string;
  url: string;
  reachable: boolean;
}

async function probeHealth(name: string, portLabel: string, url: string): Promise<ServiceHealth> {
  const start = Date.now();
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(2500) });
    const latencyMs = Date.now() - start;
    if (!res.ok) {
      return { name, portLabel, status: 'DOWN', latencyMs, detail: `HTTP ${res.status}` };
    }
    const text = await res.text();
    try {
      const json = JSON.parse(text) as { status?: string };
      const st = json.status === 'UP' ? 'UP' : 'DEGRADED';
      return { name, portLabel, status: st, latencyMs, detail: json.status };
    } catch {
      return { name, portLabel, status: 'UP', latencyMs, detail: 'ok' };
    }
  } catch (err) {
    return {
      name,
      portLabel,
      status: 'DOWN',
      latencyMs: Date.now() - start,
      detail: err instanceof Error ? err.message : 'unreachable',
    };
  }
}

async function probeLink(name: string, url: string): Promise<ToolLinkStatus> {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(1500) });
    return { name, url, reachable: res.status < 500 };
  } catch {
    return { name, url, reachable: false };
  }
}

export async function collectSystemHealth(config: ConsoleConfig) {
  const services = await Promise.all([
    probeHealth('frontend', '8080 (/)', `${config.gatewayUrl}/`),
    probeHealth('api-gateway', '8080 (/api) / 9091', `${config.gatewayMgmtUrl}/actuator/health`),
    probeHealth('catalog-service', '8081', `${config.catalogUrl}/actuator/health`),
    probeHealth('search-service', '8082', `${config.searchUrl}/actuator/health`),
    probeHealth('cart-service', '8083', `${config.cartUrl}/actuator/health`),
    probeHealth('inventory-service', '8084', `${config.inventoryUrl}/actuator/health`),
    probeHealth('order-service', '8085', `${config.orderUrl}/actuator/health`),
    probeHealth('payment-service', '8086', `${config.paymentUrl}/actuator/health`),
  ]);

  const links = await Promise.all([
    probeLink('Customer Storefront', `${config.gatewayUrl}/`),
    probeLink('Grafana', config.grafanaUrl),
    probeLink('Prometheus', config.prometheusUrl),
    probeLink('Kafka UI', config.kafkaUiUrl),
    probeLink('Jaeger Tracing', config.jaegerUrl),
  ]);

  return {
    checkedAt: new Date().toISOString(),
    services,
    links,
  };
}
