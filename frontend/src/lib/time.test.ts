import { describe, expect, it } from 'vitest'
import { addDays, fromZonedInput, today, toZonedInput } from './time'

describe('times typed into a form', () => {
  it('are read in the time zone of the organization', () => {
    expect(fromZonedInput('2026-01-15T08:30', 'Europe/Berlin')).toBe('2026-01-15T07:30:00.000Z')
    expect(fromZonedInput('2026-07-15T08:30', 'Europe/Berlin')).toBe('2026-07-15T06:30:00.000Z')
    expect(fromZonedInput('2026-01-15T08:30', 'Asia/Kolkata')).toBe('2026-01-15T03:00:00.000Z')
  })

  it('are right on the days the clocks change', () => {
    expect(fromZonedInput('2026-03-29T01:30', 'Europe/Berlin')).toBe('2026-03-29T00:30:00.000Z')
    expect(fromZonedInput('2026-03-29T03:30', 'Europe/Berlin')).toBe('2026-03-29T01:30:00.000Z')
    expect(fromZonedInput('2026-10-25T04:00', 'Europe/Berlin')).toBe('2026-10-25T03:00:00.000Z')
  })

  it('survive a round trip', () => {
    for (const zone of ['America/New_York', 'Australia/Lord_Howe', 'UTC']) {
      const iso = '2026-11-20T17:45:00.000Z'
      expect(fromZonedInput(toZonedInput(iso, zone), zone)).toBe(iso)
    }
  })
})

describe('days', () => {
  it('begin at midnight in the time zone of the organization', () => {
    const instant = Date.UTC(2026, 11, 31, 23, 30)
    expect(today('UTC', instant)).toBe('2026-12-31')
    expect(today('Europe/Berlin', instant)).toBe('2027-01-01')
  })

  it('can be counted across months', () => {
    expect(addDays('2026-03-01', -1)).toBe('2026-02-28')
    expect(addDays('2026-12-31', 1)).toBe('2027-01-01')
  })
})
