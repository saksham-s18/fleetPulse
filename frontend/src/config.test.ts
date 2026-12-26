import { describe, expect, it } from 'vitest'
import { DEFAULT_CONFIG, parseConfig } from './config'

describe('configuration', () => {
  it('takes known settings', () => {
    const tiles = { url: 'https://tiles.example.com/{z}/{x}/{y}.png', attribution: '© Example' }
    expect(
      parseConfig({ mapTiles: tiles, liveRefreshSeconds: 30, selfRegistration: true }),
    ).toEqual({
      ...DEFAULT_CONFIG,
      mapTiles: tiles,
      liveRefreshSeconds: 30,
      selfRegistration: true,
    })
  })

  it('asks no third party for a map unless it is told to', () => {
    expect(DEFAULT_CONFIG.mapTiles).toBeNull()
    expect(parseConfig({ mapTiles: { url: '', attribution: '' } }).mapTiles).toBeNull()
  })

  it.each([
    [null],
    ['text'],
    [{ liveRefreshSeconds: 0 }],
    [{ liveRefreshSeconds: '1' }],
    [{ mapTiles: { url: 'javascript:alert(1)', attribution: '' } }],
    [{ mapTiles: 5 }],
    [{ selfRegistration: 'yes' }],
  ])('falls back to safe defaults for %j', (raw) => {
    expect(parseConfig(raw)).toEqual(DEFAULT_CONFIG)
  })
})
