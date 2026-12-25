import { describe, expect, it } from 'vitest'
import { niceTicks, segments } from './scale'

describe('axis ticks', () => {
  it('are round numbers that cover the data', () => {
    expect(niceTicks(0)).toEqual([0, 1])
    expect(niceTicks(7)).toEqual([0, 2, 4, 6, 8])
    expect(niceTicks(1)).toEqual([0, 1])
    expect(niceTicks(1234)).toEqual([0, 500, 1000, 1500])
  })

  it('may be fractions only for measures that have them', () => {
    expect(niceTicks(0.8, false)).toEqual([0, 0.2, 0.4, 0.6, 0.8])
    expect(niceTicks(2)).toEqual([0, 1, 2])
  })
})

describe('line segments', () => {
  it('leave a gap where there is no figure instead of joining over it', () => {
    expect(segments([1, 2, null, 4, null, null, 7])).toEqual([[0, 1], [3], [6]])
    expect(segments([null])).toEqual([])
  })
})
