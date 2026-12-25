import { useSyncExternalStore } from 'react'

export type Theme = 'light' | 'dark'
const KEY = 'fleetpulse.theme'
const listeners = new Set<() => void>()

function preferred(): Theme {
  const chosen = localStorage.getItem(KEY)
  if (chosen === 'light' || chosen === 'dark') return chosen
  return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'
}

export function applyTheme() {
  document.documentElement.dataset.theme = preferred()
}

/** The theme in use, and a way to change it for this browser. */
export function useTheme(): [Theme, (theme: Theme) => void] {
  const theme = useSyncExternalStore(
    (listener) => {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
    () => (document.documentElement.dataset.theme === 'dark' ? 'dark' : 'light'),
  )
  return [
    theme,
    (next) => {
      localStorage.setItem(KEY, next)
      applyTheme()
      for (const listener of listeners) listener()
    },
  ]
}
