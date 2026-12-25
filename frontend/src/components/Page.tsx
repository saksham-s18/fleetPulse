import { ChevronLeft } from 'lucide-react'
import { useEffect, type ReactNode } from 'react'
import { Link, NavLink } from 'react-router'

/** The frame of every screen: one heading, its actions, and the document title. */
export function Page({
  title,
  heading,
  note,
  back,
  actions,
  children,
}: {
  /** In the browser tab; also the heading unless `heading` is given. */
  title: string
  heading?: ReactNode
  note?: ReactNode
  back?: { to: string; label: string }
  actions?: ReactNode
  children: ReactNode
}) {
  useTitle(title)
  return (
    <div className="page__inner">
      <header className="page-head">
        <div>
          {back && (
            <Link className="page-head__back" to={back.to}>
              <ChevronLeft size={16} aria-hidden />
              {back.label}
            </Link>
          )}
          <div className="page-head__title">{heading ?? <h1>{title}</h1>}</div>
          {note && <p className="page-head__note">{note}</p>}
        </div>
        {actions && <div className="actions">{actions}</div>}
      </header>
      {children}
    </div>
  )
}

export function useTitle(title: string) {
  useEffect(() => {
    document.title = `${title} | FleetPulse`
  }, [title])
}

export function Panel({
  title,
  actions,
  note,
  flush = false,
  children,
}: {
  title: string
  actions?: ReactNode
  note?: ReactNode
  /** Lets a table or list reach the edges. */
  flush?: boolean
  children: ReactNode
}) {
  return (
    <section className="panel" aria-label={title}>
      <div className="panel__head">
        <div>
          <h2>{title}</h2>
          {note && <p className="panel__note">{note}</p>}
        </div>
        {actions && <div className="actions">{actions}</div>}
      </div>
      <div className={flush ? 'panel__body panel__body--flush' : 'panel__body'}>{children}</div>
    </section>
  )
}

export function Tabs({
  label,
  tabs,
}: {
  label: string
  tabs: readonly { to: string; label: string; end?: boolean }[]
}) {
  return (
    <nav className="tabs" aria-label={label}>
      {tabs.map((tab) => (
        <NavLink key={tab.to} to={tab.to} end={tab.end ?? false}>
          {tab.label}
        </NavLink>
      ))}
    </nav>
  )
}

export function Facts({ facts }: { facts: readonly (readonly [string, ReactNode])[] }) {
  return (
    <dl className="facts">
      {facts.map(([label, value]) => (
        <div key={label}>
          <dt>{label}</dt>
          <dd>{value ?? '–'}</dd>
        </div>
      ))}
    </dl>
  )
}
