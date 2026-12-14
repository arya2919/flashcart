import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const REPO_ROOT = path.resolve(__dirname, '../../..');

export interface ConsoleConfig {
  enabled: boolean;
  port: number;
  host: '127.0.0.1';
  gatewayUrl: string;
  gatewayMgmtUrl: string;
  catalogUrl: string;
  searchUrl: string;
  cartUrl: string;
  inventoryUrl: string;
  orderUrl: string;
  paymentUrl: string;
  prometheusUrl: string;
  grafanaUrl: string;
  kafkaUiUrl: string;
  jaegerUrl: string;
  orderAdminToken: string;
  paymentSimAdminToken: string;
  postgresHost: string;
  postgresPort: string;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): ConsoleConfig {
  return {
    enabled: env.DEMO_CONSOLE_ENABLED === 'true',
    port: Number.parseInt(env.DEMO_CONSOLE_PORT || '3099', 10) || 3099,
    // Strictly loopback only — never bind 0.0.0.0
    host: '127.0.0.1',
    gatewayUrl: (env.GATEWAY_URL || 'http://127.0.0.1:8080').replace(/\/+$/, ''),
    gatewayMgmtUrl: (env.GATEWAY_MGMT_URL || 'http://127.0.0.1:19091').replace(/\/+$/, ''),
    catalogUrl: (env.CATALOG_URL || 'http://127.0.0.1:18081').replace(/\/+$/, ''),
    searchUrl: (env.SEARCH_URL || 'http://127.0.0.1:18082').replace(/\/+$/, ''),
    cartUrl: (env.CART_URL || 'http://127.0.0.1:18083').replace(/\/+$/, ''),
    inventoryUrl: (env.INVENTORY_URL || 'http://127.0.0.1:18084').replace(/\/+$/, ''),
    orderUrl: (env.ORDER_URL || 'http://127.0.0.1:18085').replace(/\/+$/, ''),
    paymentUrl: (env.PAYMENT_URL || 'http://127.0.0.1:18086').replace(/\/+$/, ''),
    prometheusUrl: (env.PROMETHEUS_URL || 'http://127.0.0.1:9090').replace(/\/+$/, ''),
    grafanaUrl: (env.GRAFANA_URL || 'http://127.0.0.1:3001').replace(/\/+$/, ''),
    kafkaUiUrl: (env.KAFKA_UI_URL || 'http://127.0.0.1:8090').replace(/\/+$/, ''),
    jaegerUrl: (env.JAEGER_URL || 'http://127.0.0.1:16686').replace(/\/+$/, ''),
    orderAdminToken: env.ORDER_ADMIN_TOKEN || '',
    paymentSimAdminToken: env.PAYMENT_SIM_ADMIN_TOKEN || '',
    postgresHost: env.POSTGRES_HOST || '127.0.0.1',
    postgresPort: env.POSTGRES_PORT || '15436',
  };
}
