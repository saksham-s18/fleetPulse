/**
 * Settings of a deployment, read from `/config.json` when the application starts, so
 * one build serves every environment. The file is public: it must never hold a secret.
 */
export interface Config {
  /** Raster map tiles, or `null` for the built-in outline map. */
  mapTiles: { url: string; attribution: string } | null
  /** How often the live map asks for new positions. */
  liveRefreshSeconds: number
  /** Whether people may create an organization themselves; the API has to allow it too. */
  selfRegistration: boolean
}

export const DEFAULT_CONFIG: Config = {
  mapTiles: null,
  liveRefreshSeconds: 15,
  selfRegistration: false,
}
const MIN_REFRESH_SECONDS = 5

let current: Config = DEFAULT_CONFIG

export function config(): Config {
  return current
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function parseTiles(raw: unknown): Config['mapTiles'] {
  if (!isRecord(raw) || typeof raw.url !== 'string') return null
  // Relative addresses are tiles served from the application's own origin.
  if (!/^(https?:\/\/|\/)/.test(raw.url)) return null
  return {
    url: raw.url,
    attribution: typeof raw.attribution === 'string' ? raw.attribution : '',
  }
}

export function parseConfig(raw: unknown): Config {
  if (!isRecord(raw)) return DEFAULT_CONFIG
  const refresh = raw.liveRefreshSeconds
  return {
    mapTiles: parseTiles(raw.mapTiles),
    liveRefreshSeconds:
      typeof refresh === 'number' && refresh >= MIN_REFRESH_SECONDS
        ? refresh
        : DEFAULT_CONFIG.liveRefreshSeconds,
    selfRegistration: raw.selfRegistration === true,
  }
}

/** A missing or broken file must not keep anybody out: the defaults work. */
export async function loadConfig(): Promise<void> {
  try {
    const response = await fetch('/config.json', { cache: 'no-cache' })
    current = response.ok ? parseConfig(await response.json()) : DEFAULT_CONFIG
  } catch {
    current = DEFAULT_CONFIG
  }
}
