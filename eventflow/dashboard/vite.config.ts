import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In development the API runs on the docker-compose ports; in production Caddy serves the
// built files and proxies /orders and /analytics on the same origin, so no CORS is needed.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/orders": "http://localhost:8000",
      "/analytics": "http://localhost:8003",
    },
  },
});
