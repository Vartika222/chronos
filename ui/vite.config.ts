import { defineConfig } from 'vitest/config'
import react from '@vitejs/plugin-react'

export default defineConfig({
  base: '/ui/',
  plugins: [react()],
  server: { proxy: { '/v1': 'http://localhost:8080' } },
  test: { environment: 'jsdom' },
})
