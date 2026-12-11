import { loadEnv, type Plugin } from "vite";
import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";
import { msw } from "msw/vite";

/**
 * Library error messages embed documentation links (React's minified error
 * decoder, React Router hints). They are never fetched, but the production bundle
 * must contain no external URLs, so the scheme is dropped from these known
 * message prefixes. scripts/check-bundle.mjs fails the build if any remain.
 */
const LIBRARY_DOC_LINKS = ["https://react.dev/", "https://reactrouter.com/", "https://github.com/ungap/"];

function stripLibraryDocLinks(): Plugin {
  return {
    name: "strip-library-doc-links",
    apply: "build",
    renderChunk(code) {
      let out = code;
      for (const link of LIBRARY_DOC_LINKS) out = out.split(link).join(link.slice("https://".length));
      return out === code ? null : { code: out, map: null };
    },
  };
}

// The dev server never opens a browser. In mock mode the request-mocking worker
// script is served by the msw plugin during development only.
export default defineConfig(({ command, mode }) => {
  const env = loadEnv(mode, process.cwd(), "");
  const proxyTarget = env.API_PROXY_TARGET || "http://127.0.0.1:8080";
  return {
    plugins: [react(), stripLibraryDocLinks(), ...(command === "serve" && mode !== "test" ? [msw({ mode: "worker-only" })] : [])],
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
      include: ["src/**/*.test.{ts,tsx}"],
    },
  };
});
