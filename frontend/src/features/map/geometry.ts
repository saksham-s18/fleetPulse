import type { LatLng } from './MapView'

/** As the API measures, so that both say the same. */
const EARTH_RADIUS_M = 6_371_008.8
const radians = (degrees: number) => (degrees * Math.PI) / 180
const degrees = (radian: number) => (radian * 180) / Math.PI

/** Metres between two points, over the surface. */
export function distance(from: LatLng, to: LatLng): number {
  const latitude = radians(to[0] - from[0])
  const longitude = radians(to[1] - from[1])
  const a =
    Math.sin(latitude / 2) ** 2 +
    Math.cos(radians(from[0])) * Math.cos(radians(to[0])) * Math.sin(longitude / 2) ** 2
  return 2 * EARTH_RADIUS_M * Math.asin(Math.min(1, Math.sqrt(a)))
}

/** Metres along straight lines through all points. */
export function length(points: readonly LatLng[]): number {
  return points.slice(1).reduce((sum, point, index) => {
    const previous = points[index]
    return previous ? sum + distance(previous, point) : sum
  }, 0)
}

/** The point `metres` east of `from`. */
export function eastOf([latitude, longitude]: LatLng, metres: number): LatLng {
  const angle = metres / EARTH_RADIUS_M
  const north = radians(latitude)
  const target = Math.asin(Math.sin(north) * Math.cos(angle))
  const turned = Math.atan2(
    Math.sin(angle) * Math.cos(north),
    Math.cos(angle) - Math.sin(north) * Math.sin(target),
  )
  const east = longitude + degrees(turned)
  return [degrees(target), ((((east + 180) % 360) + 360) % 360) - 180]
}

export function middle(from: LatLng, to: LatLng): LatLng {
  return [(from[0] + to[0]) / 2, (from[1] + to[1]) / 2]
}
