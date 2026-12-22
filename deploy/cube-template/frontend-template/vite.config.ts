import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  base: "./",
  build: {
    rolldownOptions: {
      output: { comments: { legal: true } },
    },
  },
  resolve: {
    alias: {
      "@agentos/application-runtime": "/opt/agentos/application-runtime-sdk/1.1.0/mod.ts",
      "@bokijonovm/cursorcrew": new URL(
        "./node_modules/@bokijonovm/cursorcrew/dist/index.js",
        import.meta.url,
      ).pathname,
    },
  },
  plugins: [react()],
});
