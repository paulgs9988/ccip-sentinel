import { loadEnv } from "vite";
import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";
import { msw } from "msw/vite";

// The dev server never opens a browser. In mock mode the request-mocking worker
// script is served by the msw plugin during development only.
export default defineConfig(({ command, mode }) => {
  const env = loadEnv(mode, process.cwd(), "");
  const proxyTarget = env.API_PROXY_TARGET || "http://127.0.0.1:8080";
  return {
    plugins: [react(), ...(command === "serve" && mode !== "test" ? [msw({ mode: "worker-only" })] : [])],
    server: {
      open: false,
      host: "127.0.0.1",
      port: 5173,
      proxy:
        env.VITE_API_MODE === "mock"
          ? undefined
          : {
              "/api": { target: proxyTarget, changeOrigin: false },
              "/healthz": { target: proxyTarget },
              "/readyz": { target: proxyTarget },
            },
    },
    preview: { open: false, host: "127.0.0.1", port: 4173 },
    build: {
      sourcemap: false,
      target: "es2022",
    },
    test: {
      environment: "jsdom",
      globals: true,
      setupFiles: ["./src/test/setup.ts"],
      css: false,
      restoreMocks: true,
      include: ["src/**/*.test.{ts,tsx}", "scripts/**/*.test.mjs"],
    },
  };
});
