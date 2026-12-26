import { useMemo, useState, type Dispatch, type SetStateAction } from 'react'
import { middle } from './geometry'
import type { LatLng, MapHandle } from './MapView'
import { inserted, moved, newPoint, positionOf, type Point } from './points'

const BETWEEN = 'between:'

/** Moves the points of a list on the map, and makes new ones between two of them. */
export function usePointEditor(
  points: readonly Point[],
  setPoints: Dispatch<SetStateAction<Point[]>>,
  { noun, closed }: { noun: string; closed: boolean },
) {
  // A point that is being pulled out of a line joins the list when it is let go.
  const [pulled, setPulled] = useState<{ after: string; position: LatLng } | null>(null)

  const placed = useMemo(
    () =>
      points.flatMap((point, index) => {
        const position = positionOf(point)
        return position ? [{ id: point.id, name: point.name, index, position }] : []
      }),
    [points],
  )
  const path = useMemo<LatLng[]>(
    () =>
      placed.flatMap(({ id, position }) =>
        pulled?.after === id ? [position, pulled.position] : [position],
      ),
    [placed, pulled],
  )
  const handles = useMemo<MapHandle[]>(() => {
    const between = placed.flatMap<MapHandle>(({ id, index, position }, at) => {
      const next = placed[at + 1] ?? (closed && placed.length > 2 ? placed[0] : undefined)
      return next
        ? [
            {
              id: BETWEEN + id,
              position: middle(position, next.position),
              label: `Add a ${noun.toLowerCase()} after ${noun.toLowerCase()} ${index + 1}`,
              ghost: true,
            },
          ]
        : []
    })
    const own = placed.map<MapHandle>(({ id, name, index, position }) => ({
      id,
      position,
      label: [`${noun} ${index + 1}`, name].filter(Boolean).join(': '),
      text: String(index + 1),
    }))
    return [...between, ...own]
  }, [placed, closed, noun])

  // From the newest points: the map can be pressed again before the page is drawn.
  function move(id: string, position: LatLng, done: boolean) {
    if (!id.startsWith(BETWEEN)) {
      setPoints((now) => moved(now, id, position))
      return
    }
    const after = id.slice(BETWEEN.length)
    if (!done) {
      setPulled({ after, position })
      return
    }
    setPulled(null)
    const point = newPoint(position)
    setPoints((now) => inserted(now, now.findIndex(({ id }) => id === after) + 1, point))
  }

  /** Puts a point at the end, or where one is still missing. */
  function add(position: LatLng) {
    const point = newPoint(position)
    setPoints((now) => {
      const empty = now.find(({ latitude, longitude }) => latitude === '' && longitude === '')
      return empty ? moved(now, empty.id, position) : [...now, point]
    })
  }

  return { path, handles, move, add }
}
