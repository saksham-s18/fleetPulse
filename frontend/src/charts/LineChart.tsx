import { useEffect, useId, useRef, useState, type ReactNode } from 'react'
import { Button } from '@/components/Button'
import { niceTicks, segments } from './scale'

export interface Series {
  name: string
  /** One of the validated series colours, in fixed order. */
  color: 'series-1' | 'series-2' | 'series-3'
  /** `null` where there is no figure; the line is interrupted there. */
  values: readonly (number | null)[]
}

const HEIGHT = 220
const PAD = { top: 12, right: 12, bottom: 26, left: 48 }

/** The width available, so that text keeps its size on every screen. */
function useWidth() {
  const ref = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(640)
  useEffect(() => {
    const element = ref.current
    if (!element || typeof ResizeObserver === 'undefined') return
    const observer = new ResizeObserver(([entry]) => {
      if (entry && entry.contentRect.width > 0) setWidth(entry.contentRect.width)
    })
    observer.observe(element)
    return () => observer.disconnect()
  }, [])
  return [ref, width] as const
}

/**
 * Lines over time with one axis, a crosshair (mouse, touch, arrow keys) and the same
 * figures as a table. A period that is still running is drawn as an open dot.
 */
export function LineChart({
  title,
  labels,
  names = labels,
  series,
  format,
  max,
  whole = true,
  runningLast = false,
  empty,
}: {
  title: string
  /** Short, for the axis. */
  labels: readonly string[]
  /** In full, for the readout and the table. */
  names?: readonly string[]
  series: readonly Series[]
  format: (value: number | null) => string
  /** The top of the axis when it is fixed, e.g. 1 for a rate. */
  max?: number
  whole?: boolean
  /** The last period is not over yet. */
  runningLast?: boolean
  /** Shown instead of a chart without a single figure. */
  empty: ReactNode
}) {
  const [box, width] = useWidth()
  const [active, setActive] = useState<number | null>(null)
  const [asTable, setAsTable] = useState(false)
  const heading = useId()

  const figures = series.flatMap((line) => line.values).filter((value) => value !== null)
  if (figures.length === 0) {
    return (
      <figure className="chart">
        <figcaption className="chart__head">
          <h3>{title}</h3>
        </figcaption>
        <p className="muted">{empty}</p>
      </figure>
    )
  }

  const ticks = niceTicks(max ?? Math.max(...figures), whole)
  const top = ticks.at(-1) ?? 1
  const inner = width - PAD.left - PAD.right
  const last = labels.length - 1
  const x = (index: number) => PAD.left + (last === 0 ? inner / 2 : (index / last) * inner)
  const y = (value: number) => PAD.top + (1 - value / top) * (HEIGHT - PAD.top - PAD.bottom)
  const every = Math.max(1, Math.ceil(labels.length / Math.max(2, Math.floor(inner / 72))))

  function point(clientX: number, plot: SVGSVGElement) {
    const left = plot.getBoundingClientRect().left
    const index = Math.round(((clientX - left - PAD.left) / inner) * last)
    setActive(Math.min(last, Math.max(0, index)))
  }

  return (
    <figure className="chart" aria-labelledby={heading}>
      <figcaption className="chart__head">
        <h3 id={heading}>{title}</h3>
        <Button small look="quiet" aria-pressed={asTable} onClick={() => setAsTable(!asTable)}>
          {asTable ? 'Show chart' : 'Show table'}
        </Button>
      </figcaption>
      {series.length > 1 && !asTable && (
        <ul className="legend">
          {series.map((line) => (
            <li key={line.name}>
              <span className="legend__line" style={{ background: `var(--${line.color})` }} />
              {line.name}
            </li>
          ))}
        </ul>
      )}
      {asTable ? (
        <div className="table-wrap" style={{ maxHeight: '20rem', overflowY: 'auto' }}>
          <table className="table">
            <thead>
              <tr>
                <th scope="col">Period</th>
                {series.map((line) => (
                  <th key={line.name} scope="col" className="numeric">
                    {line.name}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {names.map((name, index) => (
                <tr key={name}>
                  <th scope="row">
                    {name}
                    {runningLast && index === last && ' (not over yet)'}
                  </th>
                  {series.map((line) => (
                    <td key={line.name} className="numeric">
                      {format(line.values[index] ?? null)}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="chart__plot" ref={box}>
          <svg
            height={HEIGHT}
            viewBox={`0 0 ${width} ${HEIGHT}`}
            role="img"
            tabIndex={0}
            aria-label={`${title}. ${readout(active ?? last)}. Use the arrow keys to read other periods.`}
            onPointerMove={(event) => point(event.clientX, event.currentTarget)}
            onPointerDown={(event) => point(event.clientX, event.currentTarget)}
            onPointerLeave={() => setActive(null)}
            onBlur={() => setActive(null)}
            onKeyDown={(event) => {
              const step = { ArrowLeft: -1, ArrowRight: 1 }[event.key]
              if (step === undefined) return
              event.preventDefault()
              setActive(Math.min(last, Math.max(0, (active ?? last + (step < 0 ? 1 : 0)) + step)))
            }}
          >
            {ticks.map((tick) => (
              <g key={tick}>
                <line
                  x1={PAD.left}
                  x2={width - PAD.right}
                  y1={y(tick)}
                  y2={y(tick)}
                  stroke={tick === 0 ? 'var(--axis)' : 'var(--grid)'}
                />
                <text x={PAD.left - 8} y={y(tick) + 4} textAnchor="end">
                  {format(tick)}
                </text>
              </g>
            ))}
            {labels.map(
              (label, index) =>
                (last - index) % every === 0 && (
                  <text
                    key={label}
                    x={x(index)}
                    y={HEIGHT - 6}
                    textAnchor={index === last && last > 0 ? 'end' : 'middle'}
                  >
                    {label}
                  </text>
                ),
            )}
            {active !== null && (
              <line
                x1={x(active)}
                x2={x(active)}
                y1={PAD.top}
                y2={HEIGHT - PAD.bottom}
                stroke="var(--line-strong)"
              />
            )}
            {series.map((line) => (
              <g key={line.name} stroke={`var(--${line.color})`} fill="none">
                {segments(line.values).map((run) => (
                  <path
                    key={run[0]}
                    strokeWidth={2}
                    strokeLinejoin="round"
                    strokeLinecap="round"
                    d={run
                      .map(
                        (index, step) =>
                          `${step === 0 ? 'M' : 'L'}${x(index)},${y(line.values[index] ?? 0)}`,
                      )
                      .join('')}
                  />
                ))}
                {line.values.map((value, index) => {
                  if (value === null) return null
                  const alone =
                    (line.values[index - 1] ?? null) === null &&
                    (line.values[index + 1] ?? null) === null
                  if (index !== last && index !== active && !alone) return null
                  const open = runningLast && index === last
                  return (
                    <circle
                      key={index}
                      cx={x(index)}
                      cy={y(value)}
                      r={4.5}
                      strokeWidth={2}
                      fill={open ? 'var(--surface)' : `var(--${line.color})`}
                      stroke={open ? `var(--${line.color})` : 'var(--surface)'}
                    />
                  )
                })}
              </g>
            ))}
          </svg>
          {active !== null && (
            <div
              className="tooltip"
              style={
                x(active) > width / 2 ? { right: width - x(active) + 12 } : { left: x(active) + 12 }
              }
            >
              <div className="tooltip__title">
                {names[active]}
                {runningLast && active === last && ', not over yet'}
              </div>
              <ul>
                {series.map((line) => (
                  <li key={line.name}>
                    <span className="legend__line" style={{ background: `var(--${line.color})` }} />
                    <strong>{format(line.values[active] ?? null)}</strong> {line.name}
                  </li>
                ))}
              </ul>
            </div>
          )}
        </div>
      )}
      {runningLast && !asTable && series.some((line) => line.values[last] != null) && (
        <p className="muted">The open dot is a period that is not over yet.</p>
      )}
    </figure>
  )

  function readout(index: number) {
    const parts = series.map((line) => `${line.name}: ${format(line.values[index] ?? null)}`)
    return `${names[index] ?? ''}: ${parts.join(', ')}`
  }
}
