import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './tests',
  fullyParallel: false,
  workers: 1,
  use: {
    channel: process.env.FAULTLENS_BROWSER_CHANNEL ?? 'chrome',
    baseURL: process.env.FAULTLENS_BROWSER_URL ?? 'http://127.0.0.1:8000',
    httpCredentials: {
      username: process.env.FAULTLENS_AUTH_USER ?? 'browser-test',
      password: process.env.FAULTLENS_AUTH_PASSWORD ?? 'test-only-password',
    },
    trace: 'retain-on-failure',
  },
});
