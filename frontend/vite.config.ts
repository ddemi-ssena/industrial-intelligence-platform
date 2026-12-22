/// <reference types="vitest/config" />
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// The API runs on 127.0.0.1:8100 (`uv run --env-file .env iip-api`); proxying /api keeps the
// dashboard same-origin, so the API needs no CORS. https://vite.dev/config/
const api = { '/api': 'http://127.0.0.1:8100' }

export default defineConfig({
  plugins: [react()],
  server: { proxy: api },
  preview: { proxy: api },
  test: {
    environment: 'jsdom',
    setupFiles: ['./src/test/setup.ts'],
  },
})
