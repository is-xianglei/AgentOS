import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  base: "./",
  resolve: {
    alias: {
      "@agentos/application-runtime": "/opt/agentos/application-runtime-sdk/1.0.0/mod.ts",
    },
  },
  plugins: [react()],
});
