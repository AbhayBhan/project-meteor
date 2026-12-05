import { defineConfig } from 'vite';

const api = `http://${process.env.METEOR_API_ADDR || '127.0.0.1:8080'}`;

export default defineConfig({
  server: {
    host: '127.0.0.1',
    strictPort: true,
    proxy: {
      '/api/v1/health/': api,
      '/api/v1/admin/': api,
      '/api/v1/demo/': api,
    },
  },
});
