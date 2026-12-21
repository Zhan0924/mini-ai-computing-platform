import { defineConfig } from '@playwright/test';

export default defineConfig({
  workers: 1, // Both specs use the runner's single isolated cluster.
  use: { launchOptions: { executablePath: process.env.QA_BROWSER || undefined } },
});
