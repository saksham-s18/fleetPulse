import type { MapLine } from './MapView'

const LINES = {
  plan: ['var(--line-strong)', 'Planned route'],
  track: ['var(--accent)', 'Travelled'],
} as const

/** What the lines on a map mean, for those that are there. */
export function LineLegend({
  lines,
  travelledBy,
}: {
  lines: readonly MapLine[]
  /** Whose journey it is, unless the page is about it. */
  travelledBy?: string | undefined
}) {
  const kinds = (['plan', 'track'] as const).filter((kind) =>
    lines.some((line) => line.kind === kind),
  )
  return (
    <ul className="legend legend--padded">
      {kinds.map((kind) => {
        const [color, label] = LINES[kind]
        return (
          <li key={kind}>
            <span className="legend__line" style={{ background: color }} />
            {kind === 'track' && travelledBy ? `${label} by ${travelledBy}` : label}
          </li>
        )
      })}
    </ul>
  )
}
