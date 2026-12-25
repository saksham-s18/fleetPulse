import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vitest/config'

// The browser talks to one origin only: the API sends no CORS headers, and the
// session cookie is SameSite=Strict. Development therefore proxies /api, as the
// production web server does.
const proxy = {
  '/api': {
    target: process.env.FLEETPULSE_API_URL ?? 'http://127.0.0.1:8000',
    changeOrigin: false,
  },
}

/**
 * The policy of the production web server, so that `npm run preview`, and with it the
 * end-to-end tests, refuses what production refuses.
 */
function contentSecurityPolicy() {
  const file = new URL('./docker/nginx.conf.template', import.meta.url)
  const policy = /Content-Security-Policy "([^"]+)"/.exec(readFileSync(file, 'utf8'))?.[1]
  if (!policy) throw new Error('docker/nginx.conf.template states no Content-Security-Policy')
  // Previews are built with public/config.json, so its tile server is allowed here.
  const config = JSON.parse(
    readFileSync(new URL('./public/config.json', import.meta.url), 'utf8'),
  ) as { mapTiles: { url: string } | null }
  const tiles = config.mapTiles ? new URL(config.mapTiles.url).origin : ''
  return policy.replace('${MAP_TILE_ORIGIN}', tiles)
}

export default defineConfig({
  plugins: [react()],
  resolve: { alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) } },
  server: { port: 5173, strictPort: true, proxy },
  preview: {
    // The address the end-to-end tests wait for; `localhost` can mean IPv6 only.
    host: '127.0.0.1',
    port: 4173,
    strictPort: true,
    proxy,
    headers: { 'Content-Security-Policy': contentSecurityPolicy() },
  },
  build: { target: 'es2022', sourcemap: false },
  test: {
    environment: 'jsdom',
    environmentOptions: { jsdom: { url: 'http://localhost:3000' } },
    setupFiles: ['./src/test/setup.ts'],
    include: ['src/**/*.test.{ts,tsx}'],
    css: false,
    restoreMocks: true,
    testTimeout: 20_000,
  },
})
