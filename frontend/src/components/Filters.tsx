import { Search } from 'lucide-react'
import { useEffect, useId, useState } from 'react'
import { useDebounced } from '@/lib/hooks'

export function SelectFilter({
  label,
  value,
  options,
  all = 'All',
  onChange,
}: {
  label: string
  value: string
  options: readonly { value: string; label: string }[]
  /** What no choice means; `null` when one is always chosen. */
  all?: string | null
  onChange: (value: string) => void
}) {
  const id = useId()
  return (
    <div className="field">
      <label className="field__label" htmlFor={id}>
        {label}
      </label>
      <select
        id={id}
        className="input"
        value={value}
        onChange={(event) => onChange(event.target.value)}
      >
        {all !== null && <option value="">{all}</option>}
        {options.map((option) => (
          <option key={option.value} value={option.value}>
            {option.label}
          </option>
        ))}
      </select>
    </div>
  )
}

/** Searches while typing, but only after a pause. */
export function SearchFilter({
  label,
  value,
  maxLength,
  onChange,
}: {
  label: string
  value: string
  maxLength: number
  onChange: (value: string) => void
}) {
  const id = useId()
  const [text, setText] = useState(value)
  const [synced, setSynced] = useState(value)
  if (value !== synced) {
    // Changed from outside, e.g. by "Clear filters" or the back button.
    setSynced(value)
    if (value !== text.trim()) setText(value)
  }
  const settled = useDebounced(text)
  useEffect(() => {
    // Only what is still in the box counts; `settled` lags behind it.
    if (settled === text && settled.trim() !== value) onChange(settled.trim())
    // eslint-disable-next-line react-hooks/exhaustive-deps -- runs when typing has paused
  }, [settled])
  return (
    <div className="field field--search">
      <label className="field__label" htmlFor={id}>
        {label}
      </label>
      <div className="search">
        <Search size={16} aria-hidden />
        <input
          id={id}
          type="search"
          className="input"
          value={text}
          maxLength={maxLength}
          onChange={(event) => setText(event.target.value)}
        />
      </div>
    </div>
  )
}
