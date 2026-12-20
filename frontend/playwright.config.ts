import { defineConfig } from "@playwright/test";

export default defineConfig({
  testDir: "./tests",
  testMatch: "**/*.spec.ts",
  use: { baseURL: "http://127.0.0.1:3100", launchOptions: process.env.CHROME_PATH ? { executablePath: process.env.CHROME_PATH } : undefined },
  workers: 1,
  webServer: [
    { command: "node tests/mock-engine.mjs", url: "http://127.0.0.1:8100/health" },
    { command: `npm run ${process.env.E2E_PRODUCTION ? "start" : "dev"} -- --hostname 127.0.0.1 --port 3100`, url: "http://127.0.0.1:3100", env: { ENGINE_API_URL: "http://127.0.0.1:8100", FRONTEND_ORIGIN: "http://127.0.0.1:3100" }, timeout: 60000 },
  ],
});
