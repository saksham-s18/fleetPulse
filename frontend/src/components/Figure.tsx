import type { ReactNode } from 'react'
import type { Rate, Schemas } from '@/api/types'
import { useFormat } from '@/auth/access'

export function Figures({ children }: { children: ReactNode }) {
  return <dl className="figures">{children}</dl>
}

/** One headline number. Without data it says so in words: a dash or 0 would be a claim. */
export function Figure({
  label,
  value,
  note,
  delta,
}: {
  label: string
  /** Formatted; `null` when there is not enough data for it. */
  value: string | null
  note?: ReactNode
  delta?: ReactNode
}) {
  return (
    <div className="figure">
      <dt className="figure__label">{label}</dt>
      <dd>
        {value === null ? (
          <div className="figure__value figure__value--none">Not enough data</div>
        ) : (
          <div className="figure__value">{value}</div>
        )}
        {delta && <div className="figure__note">{delta}</div>}
        {note && <div className="figure__note">{note}</div>}
      </dd>
    </div>
  )
}

/** A rate with the counts behind it, so 100% of 2 does not look like 100% of 2,000. */
export function RateFigure({
  label,
  rate,
  of,
  delta,
}: {
  label: string
  rate: Rate
  /** What is counted, e.g. `deliveries`; without it the counts are not shown. */
  of?: string
  delta?: ReactNode
}) {
  const format = useFormat()
  return (
    <Figure
      label={label}
      value={rate.value === null ? null : format.percent(rate.value)}
      note={of && `${format.number(rate.numerator)} of ${format.number(rate.denominator)} ${of}`}
      delta={delta}
    />
  )
}

/**
 * A change against the period before. Rates change by percentage points; `goodWhen`
 * says which direction is an improvement, and nothing when neither is.
 */
export function Delta({
  change,
  rate = false,
  goodWhen,
  digits = 0,
}: {
  change: Schemas['Change'] | undefined
  rate?: boolean
  goodWhen?: 'up' | 'down'
  digits?: number
}) {
  const format = useFormat()
  if (!change || change.previous === null || change.current === null || change.change === null)
    return <>No earlier period to compare with</>
  if (change.change === 0) return <>Same as the period before</>
  const up = change.change > 0
  const size = Math.abs(change.change)
  const amount = rate
    ? `${format.number(size * 100, 1)} points`
    : change.change_ratio === null
      ? format.number(size, digits)
      : format.percent(Math.abs(change.change_ratio))
  const judged = goodWhen && ((goodWhen === 'up') === up ? 'good' : 'bad')
  return (
    <>
      <span className={judged ? `figure__delta--${judged}` : undefined}>
        {up ? '▲' : '▼'} {amount} {up ? 'more' : 'less'}
      </span>{' '}
      than the period before
    </>
  )
}
