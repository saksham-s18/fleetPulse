import { X } from 'lucide-react'
import { useId, useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { ApiError } from '@/api/errors'
import { Button, IconButton } from './Button'

/** A modal dialog. Mount it to open it; the browser keeps the focus inside. */
export function Dialog({
  title,
  onClose,
  children,
  narrow = false,
}: {
  title: string
  onClose: () => void
  children: ReactNode
  narrow?: boolean
}) {
  const ref = useRef<HTMLDialogElement>(null)
  const heading = useId()
  // A layout effect ends while the element is still in the page: only then does closing
  // it return the focus to where it was.
  useLayoutEffect(() => {
    const dialog = ref.current
    dialog?.showModal()
    return () => dialog?.close()
  }, [])
  return (
    <dialog
      ref={ref}
      className={narrow ? 'dialog dialog--narrow' : 'dialog'}
      aria-labelledby={heading}
      onCancel={(event) => {
        event.preventDefault()
        onClose()
      }}
    >
      <div className="dialog__head">
        <h2 id={heading}>{title}</h2>
        <IconButton label="Close" onClick={onClose}>
          <X size={18} aria-hidden />
        </IconButton>
      </div>
      <div className="dialog__body">{children}</div>
    </dialog>
  )
}

/** Asks before something that is hard to undo, optionally for a reason. */
export function ConfirmDialog({
  title,
  children,
  action,
  danger = false,
  reason,
  onConfirm,
  onClose,
}: {
  title: string
  children: ReactNode
  /** What the button says: the action itself, not "OK". */
  action: string
  danger?: boolean
  reason?: { label: string; required: boolean; maxLength: number }
  onConfirm: (reason: string) => Promise<unknown>
  onClose: () => void
}) {
  const [text, setText] = useState('')
  const [busy, setBusy] = useState(false)
  const [problem, setProblem] = useState<string | null>(null)
  const field = useId()

  async function confirm() {
    setBusy(true)
    setProblem(null)
    try {
      await onConfirm(text.trim())
      onClose()
    } catch (error) {
      setProblem(error instanceof ApiError ? error.message : 'Something went wrong. Try again.')
      setBusy(false)
    }
  }

  return (
    <Dialog title={title} onClose={onClose} narrow>
      <form
        className="form"
        onSubmit={(event) => {
          event.preventDefault()
          void confirm()
        }}
      >
        <div>{children}</div>
        {reason && (
          <div className="field">
            <label className="field__label" htmlFor={field}>
              {reason.label}
              {!reason.required && <span className="muted"> (optional)</span>}
            </label>
            <textarea
              id={field}
              className="input"
              value={text}
              required={reason.required}
              maxLength={reason.maxLength}
              onChange={(event) => setText(event.target.value)}
            />
          </div>
        )}
        {problem && (
          <p role="alert" className="field__error">
            {problem}
          </p>
        )}
        <div className="dialog__actions">
          <Button onClick={onClose}>Cancel</Button>
          <Button type="submit" look={danger ? 'danger' : 'primary'} disabled={busy}>
            {busy ? 'Working…' : action}
          </Button>
        </div>
      </form>
    </Dialog>
  )
}
