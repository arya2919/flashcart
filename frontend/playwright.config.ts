import { defineConfig } from '@playwright/test';

const externalBaseUrl = process.env.E2E_BASE_URL;

export default defineConfig({
  testDir: './e2e',
  timeout: 60_000,
  retries: 0,
  workers: 1,
  use: {
    baseURL: externalBaseUrl || 'http://127.0.0.1:3000',
    headless: true,
    viewport: { width: 1280, height: 800 },
  },
  ...(externalBaseUrl
    ? {}
    : {
        webServer: {
          command: 'npm run dev -- --host 127.0.0.1 --port 3000',
          url: 'http://127.0.0.1:3000',
          reuseExistingServer: true,
          timeout: 30_000,
        },
      }),
});
