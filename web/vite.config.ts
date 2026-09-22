import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

const target = process.env.GOTRADE_API ?? 'http://localhost:8080';

export default defineConfig({
  // Relative asset paths so the build works under any GitHub Pages sub-path.
  base: './',
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api': target,
      '/ws': { target: target.replace(/^http/, 'ws'), ws: true },
    },
  },
});
