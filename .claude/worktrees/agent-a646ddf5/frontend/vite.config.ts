import { defineConfig } from 'vite';
import { resolve } from 'path';

export default defineConfig({
  build: {
    rollupOptions: {
      input: {
        researcher: resolve(__dirname, 'index.html'),
        worker:     resolve(__dirname, 'worker/index.html'),
      },
    },
  },
  optimizeDeps: {
    exclude: ['@duckdb/duckdb-wasm'],
  },
  server: {
    proxy: {
      // API and WebSocket calls proxied to the Go backend in development.
      '/ws':       { target: 'ws://localhost:8080', ws: true },
      '/sessions': 'http://localhost:8080',
      '/chunks':   'http://localhost:8080',
    },
  },
});
