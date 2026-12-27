import tailwindcss from "@tailwindcss/vite";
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
      "@": new URL("./src", import.meta.url).pathname,
      "@agentos/application-runtime": "/opt/agentos/application-runtime-sdk/1.2.0/mod.ts",
      "@bokijonovm/cursorcrew": new URL(
        "./node_modules/@bokijonovm/cursorcrew/dist/index.js",
        import.meta.url,
      ).pathname,
    },
  },
  plugins: [react(), tailwindcss()],
});
