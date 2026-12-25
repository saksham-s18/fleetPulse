import { describe, expect, it } from 'vitest'
import { resolvePeriod } from './period'

const TODAY = '2026-12-25'
const none = { days: '', from: '', to: '', interval: '', compare: '' }

describe('the period of the figures', () => {
  it('is the last 30 days, today included, unless something else is chosen', () => {
    expect(resolvePeriod(none, TODAY)).toMatchObject({
      from: '2026-11-26',
      to: '2026-12-25',
      problem: null,
    })
    expect(resolvePeriod({ ...none, days: '7' }, TODAY).from).toBe('2026-12-19')
  })

  it('takes exact dates', () => {
    const period = resolvePeriod(
      { ...none, days: 'custom', from: '2026-01-01', to: '2026-01-31' },
      TODAY,
    )

    expect(period).toMatchObject({ from: '2026-01-01', to: '2026-01-31', problem: null })
  })

  it.each([
    ['2026-02-01', '2026-01-01', 'The first day is after the last one.'],
    ['2026-12-01', '2026-12-26', 'The last day is in the future.'],
    ['2025-01-01', '2026-12-01', 'Choose at most 366 days.'],
    ['', '2026-12-01', 'Choose the first and the last day.'],
    ['1999-12-31', '2000-01-31', 'Days before the year 2000 are not supported.'],
    ['nonsense', '2026-12-01', 'Choose the first and the last day.'],
  ])('says what is wrong with %s to %s, as the API would', (from, to, problem) => {
    expect(resolvePeriod({ ...none, days: 'custom', from, to }, TODAY).problem).toBe(problem)
  })

  it('groups long periods by week and month unless told otherwise', () => {
    expect(resolvePeriod({ ...none, days: '30' }, TODAY).interval).toBe('day')
    expect(resolvePeriod({ ...none, days: '90' }, TODAY).interval).toBe('week')
    expect(resolvePeriod({ ...none, days: '365' }, TODAY).interval).toBe('month')
    expect(resolvePeriod({ ...none, days: '90', interval: 'day' }, TODAY).interval).toBe('day')
  })

  it('compares with the period before only when asked', () => {
    expect(resolvePeriod(none, TODAY).compare).toBe(false)
    expect(resolvePeriod({ ...none, compare: 'yes' }, TODAY).compare).toBe(true)
  })
})
