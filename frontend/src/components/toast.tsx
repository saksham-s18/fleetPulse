import { CircleCheck, OctagonAlert, X } from 'lucide-react'
import { createContext, use, useCallback, useMemo, useState, type ReactNode } from 'react'

interface Toast {
  id: number
  tone: 'good' | 'critical'
  text: string
}

const ToastContext = createContext<(text: string, tone?: Toast['tone']) => void>(() => undefined)

export function ToastProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<Toast[]>([])
  const dismiss = useCallback(
    (id: number) => setToasts((current) => current.filter((toast) => toast.id !== id)),
    [],
  )
  const show = useCallback(
    (text: string, tone: Toast['tone'] = 'good') => {
      const id = Date.now() + Math.random()
      setToasts((current) => [...current.slice(-2), { id, tone, text }])
      // Problems stay until they are read.
      if (tone === 'good') setTimeout(() => dismiss(id), 5000)
    },
    [dismiss],
  )
  const value = useMemo(() => show, [show])
  return (
    <ToastContext value={value}>
      {children}
      <div className="toasts" role="status" aria-live="polite">
        {toasts.map((toast) => (
          <div key={toast.id} className="toast">
            {toast.tone === 'good' ? (
              <CircleCheck size={18} aria-hidden />
            ) : (
              <OctagonAlert size={18} aria-hidden />
            )}
            <p>{toast.text}</p>
            <button type="button" aria-label="Dismiss" onClick={() => dismiss(toast.id)}>
              <X size={18} aria-hidden />
            </button>
          </div>
        ))}
      </div>
    </ToastContext>
  )
}

export function useToast() {
  return use(ToastContext)
}
