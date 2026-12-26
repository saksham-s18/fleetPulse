import type { LatLng } from './MapView'

/** A point of a list that is edited on the map and in figures. */
export interface Point {
  /** Stays the same while the point is moved or the list is reordered. */
  id: string
  name: string
  /** What the inputs hold: possibly half typed. */
  latitude: string
  longitude: string
}

export function newPoint([latitude, longitude]: LatLng, name = ''): Point {
  return {
    id: crypto.randomUUID(),
    name,
    latitude: String(latitude),
    longitude: String(longitude),
  }
}

function coordinate(text: string, limit: number): number | null {
  const value = Number(text)
  return text.trim() !== '' && Number.isFinite(value) && Math.abs(value) <= limit ? value : null
}

/** Where the point is, or `null` while its figures say nothing. */
export function positionOf({ latitude, longitude }: Pick<Point, 'latitude' | 'longitude'>) {
  const north = coordinate(latitude, 90)
  const east = coordinate(longitude, 180)
  return north === null || east === null ? null : ([north, east] satisfies LatLng)
}

/** All positions, or `null` unless every point has one. */
export function positionsOf(points: readonly Point[]): LatLng[] | null {
  const positions = points.map(positionOf)
  return positions.includes(null) ? null : (positions as LatLng[])
}

export function moved(points: readonly Point[], id: string, [north, east]: LatLng): Point[] {
  return points.map((point) =>
    point.id === id ? { ...point, latitude: String(north), longitude: String(east) } : point,
  )
}

export function swapped(points: readonly Point[], index: number, by: -1 | 1): Point[] {
  const next = [...points]
  const [taken] = next.splice(index, 1)
  if (taken) next.splice(index + by, 0, taken)
  return next
}

export function inserted(points: readonly Point[], index: number, point: Point): Point[] {
  return [...points.slice(0, index), point, ...points.slice(index)]
}

/** A point to be filled in by hand. */
export function emptyPoint(): Point {
  return { id: crypto.randomUUID(), name: '', latitude: '', longitude: '' }
}
