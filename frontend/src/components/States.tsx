import type { UseQueryResult } from '@tanstack/react-query'
import { CloudOff, Info, TriangleAlert } from 'lucide-react'
import type { ReactNode } from 'react'
import { ApiError } from '@/api/errors'
import { duration } from '@/lib/format'
import { useNow } from '@/lib/hooks'
import { Button } from './Button'

export function Loading({ lines = 4, label = 'Loading' }: { lines?: number; label?: string }) {
  return (
    <div className="skeleton" role="status">
      <span className="visually-hidden" style={{ animation: 'none' }}>
        {label}
      </span>
      {Array.from({ length: lines }, (_, index) => (
        <span key={index} style={{ width: `${92 - ((index * 17) % 40)}%` }} aria-hidden />
      ))}
    </div>
  )
}

/** Nothing to show, and what to do about it. */
export function Empty({
  title,
  children,
  action,
}: {
  title: string
  children?: ReactNode
  action?: ReactNode
}) {
  return (
    <div className="state">
      <p className="state__title">{title}</p>
      {children && <p>{children}</p>}
      {action}
    </div>
  )
}

function explain(error: unknown): { title: string; text: string; retry: boolean } {
  if (!(error instanceof ApiError))
    return {
      title: 'This could not be shown',
      text: 'Something went wrong. Try again.',
      retry: true,
    }
  if (error.status === 403)
    return {
      title: 'You cannot see this',
      text: 'Your role in this organization does not include it. An owner or admin can change that.',
      retry: false,
    }
  if (error.status === 404)
    return { title: 'Not found', text: 'It was deleted, or it never existed.', retry: false }
  if (error.code === 'validation_error')
    return {
      title: 'These filters do not work',
      text: error.fieldProblems.map((problem) => problem.message).join(' ') || error.message,
      retry: false,
    }
  return { title: 'This could not be loaded', text: error.message, retry: true }
}

export function ErrorState({ error, onRetry }: { error: unknown; onRetry?: () => void }) {
  const { title, text, retry } = explain(error)
  return (
    <div className="state" role="alert">
      <p className="state__title">{title}</p>
      <p>{text}</p>
      {retry && onRetry && <Button onClick={onRetry}>Try again</Button>}
    </div>
  )
}

export function Notice({
  tone = 'info',
  children,
  action,
}: {
  tone?: 'info' | 'warning' | 'critical'
  children: ReactNode
  action?: ReactNode
}) {
  const Icon = tone === 'info' ? Info : TriangleAlert
  return (
    <div className={`notice notice--${tone}`}>
      <Icon size={18} aria-hidden className={`tone-${tone}`} />
      <div className="notice__text">{children}</div>
      {action}
    </div>
  )
}

/** Says so when what is on screen could not be brought up to date. */
export function OutdatedNotice({ since, onRetry }: { since: number; onRetry: () => void }) {
  const now = useNow()
  return (
    <div className="notice notice--warning" role="status">
      <CloudOff size={18} aria-hidden />
      <div className="notice__text">
        Not updating. This is from {duration((now - since) / 1000)} ago.
      </div>
      <Button small onClick={onRetry}>
        Try again
      </Button>
    </div>
  )
}

/** Shows the data of a query, or whichever of the other states it is in. */
export function QueryView<T>({
  query,
  lines,
  children,
}: {
  query: UseQueryResult<T>
  lines?: number
  children: (data: T) => ReactNode
}) {
  if (query.data === undefined) {
    if (query.isError) {
      return <ErrorState error={query.error} onRetry={() => void query.refetch()} />
    }
    return <Loading {...(lines === undefined ? {} : { lines })} />
  }
  return (
    <>
      {query.isError && (
        <OutdatedNotice since={query.dataUpdatedAt} onRetry={() => void query.refetch()} />
      )}
      <div className={query.isPlaceholderData ? 'query refreshing' : 'query'}>
        {children(query.data)}
      </div>
    </>
  )
}
