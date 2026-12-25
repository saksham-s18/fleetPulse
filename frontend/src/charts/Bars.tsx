/** Amounts side by side, each with its figure. One colour: length is what differs. */
export function Bars({
  label,
  rows,
  format = (value) => value.toLocaleString('en-GB'),
}: {
  label: string
  rows: readonly { name: string; value: number }[]
  format?: (value: number) => string
}) {
  const top = Math.max(...rows.map((row) => row.value), 0)
  return (
    <ul className="bars" aria-label={label}>
      {rows.map((row) => (
        <li key={row.name}>
          <span>{row.name}</span>
          <span className="bars__track" aria-hidden>
            {row.value > 0 && (
              <span
                className="bars__bar"
                style={{ display: 'block', width: `${(row.value / top) * 100}%` }}
              />
            )}
          </span>
          <span className="bars__value">{format(row.value)}</span>
        </li>
      ))}
    </ul>
  )
}

export function Meter({ label, value }: { label: string; value: number }) {
  const percent = Math.round(Math.min(1, Math.max(0, value)) * 100)
  return (
    <span className="meter" role="img" aria-label={`${label}: ${percent}%`}>
      <span style={{ width: `${percent}%` }} />
    </span>
  )
}

/** One whole in ordered stages. The legend carries every amount, also of narrow parts. */
export function StageBar({
  label,
  parts,
}: {
  label: string
  parts: readonly { name: string; value: number }[]
}) {
  const total = parts.reduce((sum, part) => sum + part.value, 0)
  return (
    <div className="chart">
      <div className="split" aria-hidden>
        {total === 0 && (
          <div className="split__part" style={{ flex: 1, background: 'var(--line)' }} />
        )}
        {parts.map(
          (part, index) =>
            part.value > 0 && (
              <div
                key={part.name}
                className="split__part"
                title={`${part.name}: ${part.value}`}
                style={{
                  flex: `${part.value} 1 0`,
                  background: `var(--stage-${index + 1})`,
                }}
              />
            ),
        )}
      </div>
      <ul className="legend" aria-label={label}>
        {parts.map((part, index) => (
          <li key={part.name}>
            <span
              className="legend__block"
              style={{ background: `var(--stage-${index + 1})` }}
              aria-hidden
            />
            {part.name}: {part.value.toLocaleString('en-GB')}
          </li>
        ))}
      </ul>
    </div>
  )
}
