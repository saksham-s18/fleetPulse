import { useId, useState, type ReactNode } from 'react'
import { useRead } from '@/api/queries'
import { useDebounced } from '@/lib/hooks'
import { ErrorState, Loading } from './States'

export interface Choice {
  id: string
  label: ReactNode
  note?: string
  /** Shown, so that nobody looks for it in vain, but not to be chosen. */
  disabled?: boolean
}

/** Finds one record by typing part of its name, for lists too long for a select. */
export function Picker({
  label,
  source,
  find,
  value,
  onChange,
  none,
  taken,
}: {
  label: string
  /** Names what is searched, for caching. */
  source: readonly unknown[]
  find: (text: string | undefined, signal: AbortSignal) => Promise<Choice[]>
  value: string
  onChange: (id: string) => void
  /** What to say when nothing can be chosen. */
  none: string
  /** Records that are in use, and by what. */
  taken?: ReadonlyMap<string, string> | undefined
}) {
  const id = useId()
  const [text, setText] = useState('')
  const settled = useDebounced(text.trim())
  const choices = useRead(
    ['picker', ...source, settled],
    (signal) => find(settled || undefined, signal),
    { keep: true },
  )
  return (
    <fieldset className="field">
      <legend className="field__label">{label}</legend>
      <input
        type="search"
        className="input"
        aria-label={`Search: ${label}`}
        placeholder="Type to search"
        maxLength={32}
        value={text}
        onChange={(event) => setText(event.target.value)}
      />
      {choices.isPending ? (
        <Loading lines={2} />
      ) : choices.isError ? (
        <ErrorState error={choices.error} onRetry={() => void choices.refetch()} />
      ) : choices.data.length === 0 ? (
        <p className="muted">{settled ? `Nothing matches “${settled}”.` : none}</p>
      ) : (
        <div className="picker">
          {choices.data.map((choice) => {
            const user = taken?.get(choice.id)
            const note = [choice.note, user !== undefined && `on ${user}`].filter(Boolean)
            return (
              <label key={choice.id} className="check">
                <input
                  type="radio"
                  name={id}
                  // Without `required` once chosen: a search may hide the choice.
                  required={value === ''}
                  value={choice.id}
                  checked={value === choice.id}
                  disabled={choice.disabled === true || user !== undefined}
                  onChange={() => onChange(choice.id)}
                />
                <span>
                  {choice.label} <span className="muted">{note.join(', ')}</span>
                </span>
              </label>
            )
          })}
        </div>
      )}
    </fieldset>
  )
}
