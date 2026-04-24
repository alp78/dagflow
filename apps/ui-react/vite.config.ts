import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const apiTarget = "http://localhost:8000";

export default defineConfig({
  plugins: [react()],
  server: {
    host: "0.0.0.0",
    port: 3000,
    proxy: {
      "/w": apiTarget,
      "/auth": apiTarget,
      "/review": apiTarget,
      "/workflow": apiTarget,
      "/workflows": apiTarget,
      "/pipelines": apiTarget,
      "/datasets": apiTarget,
      "/audit": apiTarget,
      "/ai": apiTarget,
      "/workbench": apiTarget,
      "/health": apiTarget,
      "/failures": apiTarget,
      "/lineage": apiTarget,
      "/queries": apiTarget,
      "/docs": apiTarget,
      "/openapi.json": apiTarget,
    },
  },
});
