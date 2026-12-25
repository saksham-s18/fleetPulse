import type { ReactNode } from 'react'

/**
 * Origin, destination and how far in between. Without a known progress there is no
 * vehicle on the line: its place is not guessed from the status.
 */
export function TripLine({
  origin,
  destination,
  progress,
  originNote,
  destinationNote,
}: {
  origin: string
  destination: string
  /** 0 to 1, or `null` when it is not known. */
  progress: number | null
  originNote?: ReactNode
  destinationNote?: ReactNode
}) {
  const known = progress !== null
  const percent = known ? Math.round(Math.min(1, Math.max(0, progress)) * 100) : 0
  return (
    <div className="tripline">
      <div className="tripline__ends">
        <div>
          <div className="tripline__place">{origin}</div>
          {originNote && <div className="muted">{originNote}</div>}
        </div>
        <div>
          <div className="tripline__place">{destination}</div>
          {destinationNote && <div className="muted">{destinationNote}</div>}
        </div>
      </div>
      <div
        className="tripline__road"
        role="img"
        aria-label={known ? `${percent}% of the route covered` : 'Progress is not known'}
      >
        {known && (
          <>
            <div className="tripline__done" style={{ width: `${percent}%` }} />
            <div
              className="tripline__vehicle"
              style={{ left: `clamp(0.5625rem, ${percent}%, calc(100% - 0.5625rem))` }}
            />
          </>
        )}
      </div>
    </div>
  )
}
