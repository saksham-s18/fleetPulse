import { act, renderHook } from '@testing-library/react'
import { useState } from 'react'
import { expect, test } from 'vitest'
import { emptyPoint, newPoint, type Point } from './points'
import { usePointEditor } from './usePointEditor'

function edit(initial: Point[]) {
  return renderHook(() => {
    const [points, setPoints] = useState(initial)
    return { points, editor: usePointEditor(points, setPoints, { noun: 'Stop', closed: false }) }
  })
}
const places = (points: readonly Point[]) => points.map((point) => Number(point.latitude))

test('keeps every point when the map is pressed faster than the page is drawn', () => {
  const { result } = edit([])
  const { add } = result.current.editor
  act(() => {
    add([1, 1])
    add([2, 2])
    add([3, 3])
  })
  expect(places(result.current.points)).toEqual([1, 2, 3])
})

test('fills the missing points first, one press each', () => {
  const { result } = edit([emptyPoint(), emptyPoint()])
  const { add } = result.current.editor
  act(() => {
    add([1, 1])
    add([2, 2])
    add([3, 3])
  })
  expect(places(result.current.points)).toEqual([1, 2, 3])
})

test('does not undo a press with a move that was already under way', () => {
  const [first, second] = [newPoint([1, 1]), newPoint([2, 2])]
  const { result } = edit([first, second])
  const { add, move } = result.current.editor
  act(() => {
    add([3, 3])
    move(first.id, [9, 9], true)
    move(`between:${first.id}`, [5, 5], true)
  })
  expect(places(result.current.points)).toEqual([9, 5, 2, 3])
})
