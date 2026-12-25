import { useId } from 'react'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { SelectFilter } from '@/components/Filters'
import { addDays } from '@/lib/time'
import type { usePeriod } from './period'

const PRESETS = [
  { value: '7', label: 'Last 7 days' },
  { value: '30', label: 'Last 30 days' },
  { value: '90', label: 'Last 90 days' },
  { value: '365', label: 'Last 365 days' },
  { value: 'custom', label: 'Other days' },
]

/** One row above everything it applies to. */
export function PeriodFilter({
  state: { values, update, now, period },
  grouped = false,
}: {
  state: ReturnType<typeof usePeriod>
  /** Whether there is a trend to group by day, week or month. */
  grouped?: boolean
}) {
  const id = useId()
  const custom = values.days === 'custom'
  return (
    <>
      <div className="filters">
        <SelectFilter
          label="Period"
          value={values.days || '30'}
          all={null}
          options={PRESETS}
          onChange={(days) =>
            update(
              days === 'custom'
                ? { days, from: addDays(now, -29), to: now }
                : { days: days === '30' ? '' : days, from: '', to: '' },
            )
          }
        />
        {custom &&
          (['from', 'to'] as const).map((name) => (
            <div key={name} className="field">
              <label className="field__label" htmlFor={`${id}-${name}`}>
                {name === 'from' ? 'First day' : 'Last day'}
              </label>
              <input
                id={`${id}-${name}`}
                type="date"
                className="input"
                value={values[name]}
                max={now}
                aria-invalid={period.problem !== null}
                onChange={(event) => update({ [name]: event.target.value })}
              />
            </div>
          ))}
        {grouped && (
          <SelectFilter
            label="Group by"
            value={period.interval}
            all={null}
            options={[
              { value: 'day', label: 'Day' },
              { value: 'week', label: 'Week' },
              { value: 'month', label: 'Month' },
            ]}
            onChange={(interval) => update({ interval })}
          />
        )}
        <label className="check">
          <input
            type="checkbox"
            checked={period.compare}
            onChange={(event) => update({ compare: event.target.checked ? 'yes' : '' })}
          />
          <span>Compare with the period before</span>
        </label>
      </div>
      {period.problem && (
        <p role="alert" className="field__error">
          {period.problem}
        </p>
      )}
    </>
  )
}

/** Which days an answer is about, and how final it is. */
export function PeriodNote({
  period,
  generatedAt,
}: {
  period: Schemas['PeriodRead']
  generatedAt: string
}) {
  const { format, settings } = useAccess()
  return (
    <p className="muted">
      {format.day(period.first_day)} to {format.day(period.last_day)}
      {!period.is_complete && '. The last day is not over yet, so its figures will still change'}.
      Days are in {settings.timezone}. Calculated at {format.time(generatedAt)}.
    </p>
  )
}
