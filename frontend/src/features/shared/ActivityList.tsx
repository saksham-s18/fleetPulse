import type { UseQueryResult } from '@tanstack/react-query'
import { History } from 'lucide-react'
import type { PageOf, Schemas } from '@/api/types'
import { useFormat } from '@/auth/access'
import { Empty, QueryView } from '@/components/States'
import { Pager } from '@/components/Table'
import { humanize } from '@/lib/format'

/** Details worth reading; ids say nothing to a person. */
function describe(details: Record<string, unknown>): string {
  return Object.entries(details)
    .filter(([key, value]) => value !== null && value !== '' && !key.endsWith('_id'))
    .map(([key, value]) => {
      const text = Array.isArray(value) ? value.join(', ') : plain(value)
      return text && `${humanize(key)}: ${text.replaceAll('_', ' ')}`
    })
    .filter(Boolean)
    .join('. ')
}

function plain(value: unknown): string {
  return typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean'
    ? String(value)
    : ''
}

/** What was changed on a record, from the audit trail. */
export function ActivityList({
  query,
  onPage,
  actor,
}: {
  query: UseQueryResult<PageOf<Schemas['ActivityRead']>>
  onPage: (page: number) => void
  /** Names who did it, where that is not the point of the page. */
  actor?: (event: Schemas['ActivityRead']) => string
}) {
  const format = useFormat()
  return (
    <QueryView query={query}>
      {(page) =>
        page.items.length === 0 ? (
          <Empty title="Nothing recorded yet" />
        ) : (
          <>
            <ul className="feed">
              {page.items.map((event) => (
                <li key={event.id}>
                  <span className="feed__icon">
                    <History size={16} aria-hidden className="muted" />
                  </span>
                  <span className="feed__title">
                    {humanize(event.action)}
                    {event.outcome !== 'success' && ` (${event.outcome})`}
                  </span>
                  <time className="feed__meta" dateTime={event.occurred_at}>
                    {format.dateTime(event.occurred_at)}
                  </time>
                  {actor && <span className="feed__text">{actor(event)}</span>}
                  {describe(event.details) && (
                    <span className="feed__text">{describe(event.details)}</span>
                  )}
                </li>
              ))}
            </ul>
            <Pager page={page} onPage={onPage} noun={['entry', 'entries']} />
          </>
        )
      }
    </QueryView>
  )
}
