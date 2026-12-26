import { useId, useState, type ReactNode } from 'react'
import { ApiError } from '@/api/errors'
import { Button } from './Button'

export interface Field<Name extends string = string> {
  /** The name in the request; nested ones are written `origin.latitude`. */
  name: Name
  label: string
  kind?:
    | 'text'
    | 'email'
    | 'tel'
    | 'number'
    | 'select'
    | 'textarea'
    | 'date'
    | 'datetime'
    | 'check'
    | 'new-password'
  required?: boolean
  hint?: string
  options?: readonly { value: string; label: string }[]
  minLength?: number
  maxLength?: number
  min?: number
  max?: number
  step?: number | 'any'
  wide?: boolean
  /** For password managers. */
  autoComplete?: string
}

export interface FieldGroup<Name extends string = string> {
  legend?: string
  fields: readonly Field<Name>[]
}

/** Every value is the text of its input; a check is `"true"` or `""`. */
export type FormValues<Name extends string> = Record<Name, string>

const INPUT_TYPE: Partial<Record<NonNullable<Field['kind']>, string>> = {
  datetime: 'datetime-local',
  'new-password': 'password',
}

/** Which field a validation problem of the API belongs to. */
function problemsByField(error: ApiError, names: readonly string[]) {
  const byField: Record<string, string> = {}
  const others: string[] = []
  for (const problem of error.fieldProblems) {
    const path = problem.location.slice(1)
    const name = names.find((candidate) => candidate === path.join('.')) ?? path[0] ?? ''
    if (names.includes(name)) byField[name] ??= problem.message
    else others.push(problem.message)
  }
  return { byField, others }
}

/**
 * A form that knows its fields. The browser checks what the field says (required,
 * length, range), the API decides, and its answer is shown next to the field it is about.
 */
export function EntityForm<Name extends string>({
  groups,
  initial,
  action,
  onSubmit,
  onCancel,
  children,
}: {
  groups: readonly FieldGroup<Name>[]
  initial?: Partial<FormValues<Name>>
  action: string
  onSubmit: (values: FormValues<Name>) => Promise<unknown>
  onCancel?: () => void
  children?: ReactNode
}) {
  const fields = groups.flatMap((group) => group.fields)
  const [values, setValues] = useState(
    () =>
      Object.fromEntries(
        fields.map((field) => [field.name, initial?.[field.name] ?? '']),
      ) as FormValues<Name>,
  )
  const [busy, setBusy] = useState(false)
  const [problems, setProblems] = useState<Record<string, string>>({})
  const [general, setGeneral] = useState<string | null>(null)

  async function submit() {
    setBusy(true)
    setProblems({})
    setGeneral(null)
    try {
      await onSubmit(values)
    } catch (error) {
      if (!(error instanceof ApiError)) {
        setGeneral('Something went wrong. Try again.')
      } else {
        const { byField, others } = problemsByField(
          error,
          fields.map((field) => field.name),
        )
        setProblems(byField)
        if (others.length > 0) setGeneral(others.join(' '))
        else if (Object.keys(byField).length === 0) setGeneral(error.message)
      }
    } finally {
      setBusy(false)
    }
  }

  return (
    <form
      className="form"
      onSubmit={(event) => {
        event.preventDefault()
        void submit()
      }}
    >
      {groups.map((group, index) => (
        <fieldset key={group.legend ?? index}>
          {group.legend && <legend>{group.legend}</legend>}
          <div className="form__grid">
            {group.fields.map((field) => (
              <FormField
                key={field.name}
                field={field}
                value={values[field.name]}
                problem={problems[field.name]}
                onChange={(value) => setValues((current) => ({ ...current, [field.name]: value }))}
              />
            ))}
          </div>
        </fieldset>
      ))}
      {children}
      {general && (
        <p role="alert" className="field__error">
          {general}
        </p>
      )}
      <div className="dialog__actions">
        {onCancel && <Button onClick={onCancel}>Cancel</Button>}
        <Button type="submit" look="primary" disabled={busy}>
          {busy ? 'Saving…' : action}
        </Button>
      </div>
    </form>
  )
}

function FormField({
  field,
  value,
  problem,
  onChange,
}: {
  field: Field
  value: string
  problem: string | undefined
  onChange: (value: string) => void
}) {
  const id = useId()
  const kind = field.kind ?? 'text'
  const describedBy = [field.hint && `${id}-hint`, problem && `${id}-problem`]
    .filter(Boolean)
    .join(' ')
  const common = {
    id,
    name: field.name,
    required: field.required,
    'aria-invalid': problem !== undefined,
    'aria-describedby': describedBy || undefined,
  }
  const className = field.wide || kind === 'textarea' ? 'field form__wide' : 'field'

  if (kind === 'check') {
    return (
      <div className={className}>
        <label className="check">
          <input
            {...common}
            type="checkbox"
            checked={value === 'true'}
            onChange={(event) => onChange(event.target.checked ? 'true' : '')}
          />
          <span>{field.label}</span>
        </label>
        <Notes id={id} hint={field.hint} problem={problem} />
      </div>
    )
  }
  return (
    <div className={className}>
      <label className="field__label" htmlFor={id}>
        {field.label}
        {!field.required && <span className="muted"> (optional)</span>}
      </label>
      {kind === 'select' ? (
        <select
          {...common}
          className="input"
          value={value}
          onChange={(event) => onChange(event.target.value)}
        >
          {(!field.required || value === '') && (
            <option value="">{field.required ? 'Choose…' : 'Not set'}</option>
          )}
          {field.options?.map((option) => (
            <option key={option.value} value={option.value}>
              {option.label}
            </option>
          ))}
        </select>
      ) : kind === 'textarea' ? (
        <textarea
          {...common}
          className="input"
          value={value}
          maxLength={field.maxLength}
          onChange={(event) => onChange(event.target.value)}
        />
      ) : (
        <input
          {...common}
          className="input"
          type={INPUT_TYPE[kind] ?? kind}
          autoComplete={kind === 'new-password' ? kind : field.autoComplete}
          value={value}
          minLength={field.minLength}
          maxLength={field.maxLength}
          min={field.min}
          max={field.max}
          step={kind === 'number' ? (field.step ?? 'any') : undefined}
          onChange={(event) => onChange(event.target.value)}
        />
      )}
      <Notes id={id} hint={field.hint} problem={problem} />
    </div>
  )
}

function Notes({
  id,
  hint,
  problem,
}: {
  id: string
  hint: string | undefined
  problem: string | undefined
}) {
  return (
    <>
      {hint && (
        <p id={`${id}-hint`} className="field__hint">
          {hint}
        </p>
      )}
      {problem && (
        <p id={`${id}-problem`} role="alert" className="field__error">
          {problem}
        </p>
      )}
    </>
  )
}

/** The fields whose text was changed, for a PATCH that touches nothing else. */
export function changedValues<Name extends string>(
  before: Partial<FormValues<Name>>,
  after: FormValues<Name>,
): Partial<FormValues<Name>> {
  return Object.fromEntries(
    Object.entries<string>(after).filter(([name, value]) => value !== (before[name as Name] ?? '')),
  ) as Partial<FormValues<Name>>
}

/** Options for a select from the identifiers of an API enumeration. */
export function optionsFrom<T extends string>(labels: Record<T, string>) {
  return Object.entries<string>(labels).map(([value, label]) => ({ value, label }))
}
