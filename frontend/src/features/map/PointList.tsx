import { ArrowDown, ArrowUp, X } from 'lucide-react'
import { IconButton } from '@/components/Button'
import { swapped, type Point } from './points'

/** The points of a map as text: everything the map can do also works without it. */
export function PointList({
  label,
  noun,
  points,
  named = false,
  minimum,
  onChange,
}: {
  label: string
  /** What one point is, e.g. `Stop`. */
  noun: string
  points: readonly Point[]
  /** Whether points have names. */
  named?: boolean
  /** Fewer make no sense, so the last ones cannot be removed. */
  minimum: number
  onChange: (points: Point[]) => void
}) {
  const change = (id: string, fields: Partial<Point>) =>
    onChange(points.map((point) => (point.id === id ? { ...point, ...fields } : point)))
  return (
    <ol className="points" aria-label={label}>
      {points.map((point, index) => {
        const name = `${noun} ${index + 1}`
        return (
          <li key={point.id}>
            <span className="points__number" aria-hidden>
              {index + 1}
            </span>
            <div className="points__fields">
              {named && (
                <input
                  className="input"
                  aria-label={`${name}: name`}
                  placeholder="Name (optional)"
                  maxLength={120}
                  value={point.name}
                  onChange={(event) => change(point.id, { name: event.target.value })}
                />
              )}
              <div className="points__position">
                <input
                  className="input"
                  type="number"
                  step="any"
                  min={-90}
                  max={90}
                  required
                  aria-label={`${name}: latitude`}
                  placeholder="Latitude"
                  value={point.latitude}
                  onChange={(event) => change(point.id, { latitude: event.target.value })}
                />
                <input
                  className="input"
                  type="number"
                  step="any"
                  min={-180}
                  max={180}
                  required
                  aria-label={`${name}: longitude`}
                  placeholder="Longitude"
                  value={point.longitude}
                  onChange={(event) => change(point.id, { longitude: event.target.value })}
                />
              </div>
            </div>
            <div className="points__tools">
              {named && (
                <>
                  <IconButton
                    label={`Move ${name} up`}
                    disabled={index === 0}
                    onClick={() => onChange(swapped(points, index, -1))}
                  >
                    <ArrowUp size={16} aria-hidden />
                  </IconButton>
                  <IconButton
                    label={`Move ${name} down`}
                    disabled={index === points.length - 1}
                    onClick={() => onChange(swapped(points, index, 1))}
                  >
                    <ArrowDown size={16} aria-hidden />
                  </IconButton>
                </>
              )}
              <IconButton
                label={`Remove ${name}`}
                disabled={points.length <= minimum}
                onClick={() => onChange(points.filter((item) => item.id !== point.id))}
              >
                <X size={16} aria-hidden />
              </IconButton>
            </div>
          </li>
        )
      })}
    </ol>
  )
}
