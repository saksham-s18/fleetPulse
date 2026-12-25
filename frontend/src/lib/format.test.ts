import { describe, expect, it } from 'vitest'
import { createFormat, duration, humanize } from './format'

const berlin = createFormat({ timezone: 'Europe/Berlin', distanceUnit: 'km' })
const miles = createFormat({ timezone: 'UTC', distanceUnit: 'mi' })

describe('format', () => {
  it('shows instants in the time zone of the organization', () => {
    expect(berlin.dateTime('2026-12-25T23:30:00Z')).toBe('26 Dec 2026, 00:30')
    expect(berlin.day('2026-12-25')).toBe('25 Dec 2026')
  })

  it('never turns a missing figure into zero', () => {
    for (const missing of [null, undefined]) {
      expect(berlin.number(missing)).toBe('–')
      expect(berlin.distanceKm(missing)).toBe('–')
      expect(berlin.percent(missing)).toBe('–')
      expect(berlin.dateTime(missing)).toBe('–')
      expect(duration(missing)).toBe('–')
    }
    expect(berlin.number(0)).toBe('0')
  })

  it('converts distances and speeds to the unit of the organization', () => {
    expect(berlin.distanceKm(1234.5)).toBe('1,235 km')
    expect(miles.distanceKm(100)).toBe('62.1 mi')
    expect(berlin.speed(83.4)).toBe('83 km/h')
    expect(miles.speed(100)).toBe('62 mph')
  })

  it('writes durations the way people say them', () => {
    expect(duration(42)).toBe('42 s')
    expect(duration(125)).toBe('2 min')
    expect(duration(3 * 3600 + 5 * 60)).toBe('3 h 5 min')
    expect(duration(2 * 86400 + 3600)).toBe('2 d 1 h')
  })

  it('makes identifiers readable', () => {
    expect(humanize('severely_delayed')).toBe('Severely delayed')
    expect(humanize('ROUTE_DEVIATION')).toBe('Route deviation')
  })
})
