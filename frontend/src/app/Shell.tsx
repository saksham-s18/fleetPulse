import {
  Bell,
  Building2,
  CalendarClock,
  ChartColumn,
  IdCard,
  LayoutDashboard,
  LogOut,
  Map as MapIcon,
  MapPinned,
  Menu,
  Moon,
  Package,
  Radio,
  Route as RouteIcon,
  Siren,
  Sun,
  Truck,
  Wrench,
  type LucideIcon,
} from 'lucide-react'
import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { Link, NavLink, Outlet, useLocation } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Permission } from '@/api/types'
import { useAccess } from '@/auth/access'
import { humanize } from '@/lib/format'
import { useTheme } from '@/lib/theme'

interface Item {
  to: string
  label: string
  icon: LucideIcon
  needs: Permission[]
  count?: 'unread'
}

const GROUPS: { name: string; items: Item[] }[] = [
  {
    name: 'Now',
    items: [
      {
        to: '/',
        label: 'Overview',
        icon: LayoutDashboard,
        needs: ['analytics:read', 'vehicle:read', 'shipment:read', 'driver:read', 'route:read'],
      },
      {
        to: '/map',
        label: 'Live map',
        icon: MapIcon,
        needs: ['location:read', 'vehicle:read'],
      },
      { to: '/alerts', label: 'Alerts', icon: Siren, needs: ['alert:read'] },
      {
        to: '/notifications',
        label: 'Notifications',
        icon: Bell,
        needs: ['notification:read'],
        count: 'unread',
      },
    ],
  },
  {
    name: 'Operations',
    items: [
      { to: '/shipments', label: 'Shipments', icon: Package, needs: ['shipment:read'] },
      { to: '/vehicles', label: 'Vehicles', icon: Truck, needs: ['vehicle:read'] },
      { to: '/drivers', label: 'Drivers', icon: IdCard, needs: ['driver:read'] },
      { to: '/devices', label: 'Devices', icon: Radio, needs: ['device:read'] },
      { to: '/maintenance', label: 'Maintenance', icon: Wrench, needs: ['vehicle:read'] },
      { to: '/routes', label: 'Routes', icon: RouteIcon, needs: ['route:read'] },
      { to: '/geofences', label: 'Geofences', icon: MapPinned, needs: ['geofence:read'] },
    ],
  },
  {
    name: 'Figures',
    items: [
      { to: '/analytics', label: 'Analytics', icon: ChartColumn, needs: ['analytics:read'] },
      { to: '/reports', label: 'Reports', icon: CalendarClock, needs: ['analytics:read'] },
    ],
  },
  {
    name: 'Administration',
    items: [
      {
        to: '/organization',
        label: 'Organization',
        icon: Building2,
        needs: ['organization:read'],
      },
    ],
  },
]

const UNREAD_REFRESH_MS = 60_000

function useUnread(): number {
  const { can } = useAccess()
  const unread = useRead(
    ['notifications', 'unread'],
    (signal) => call(api.GET('/api/v1/notifications/unread-count', { signal })),
    { enabled: can('notification:read'), refetchInterval: UNREAD_REFRESH_MS },
  )
  return unread.data?.unread ?? 0
}

export function Shell() {
  const { organization } = useAccess()
  const unread = useUnread()
  const { pathname } = useLocation()
  const main = useRef<HTMLElement>(null)
  // The drawer belongs to the page it was opened on, so following a link closes it.
  const [drawerOn, setDrawerOn] = useState<string | null>(null)

  const first = useRef(true)
  useEffect(() => {
    // Take keyboard and screen reader users to the new page, but not on arrival.
    if (first.current) first.current = false
    else main.current?.focus()
    window.scrollTo(0, 0)
  }, [pathname])

  return (
    <>
      <a className="skip-link" href="#main">
        Skip to content
      </a>
      <div className="shell">
        <aside className="shell__rail" aria-label="FleetPulse">
          <Rail unread={unread} />
        </aside>
        <header className="topbar">
          <button
            type="button"
            className="topbar__button"
            aria-label="Menu"
            onClick={() => setDrawerOn(pathname)}
          >
            <Menu size={22} aria-hidden />
          </button>
          <span className="topbar__name">{organization.name}</span>
          <Link
            className="topbar__button"
            to="/notifications"
            aria-label={`Notifications, ${unread} unread`}
          >
            <Bell size={20} aria-hidden />
            {unread > 0 && <span className="topbar__count">{unread > 99 ? '99+' : unread}</span>}
          </Link>
        </header>
        {drawerOn === pathname && <Drawer unread={unread} onClose={() => setDrawerOn(null)} />}
        <main
          id="main"
          ref={main}
          tabIndex={-1}
          className={pathname === '/map' ? undefined : 'page'}
        >
          <Outlet />
        </main>
      </div>
    </>
  )
}

function Drawer({ unread, onClose }: { unread: number; onClose: () => void }) {
  const ref = useRef<HTMLDialogElement>(null)
  // As in Dialog: closed while still in the page, so the focus returns to the button.
  useLayoutEffect(() => {
    const dialog = ref.current
    dialog?.showModal()
    return () => dialog?.close()
  }, [])
  return (
    <dialog
      ref={ref}
      className="drawer"
      aria-label="Menu"
      onCancel={onClose}
      onClick={(event) => {
        if (event.target === event.currentTarget) onClose()
      }}
    >
      <Rail unread={unread} />
    </dialog>
  )
}

function Rail({ unread }: { unread: number }) {
  const { can, organization, role, memberships, switchOrganization, user, signOut } = useAccess()
  const [theme, setTheme] = useTheme()
  const known = memberships.some((item) => item.organization.id === organization.id)
  return (
    <div className="rail">
      <div className="rail__brand">FleetPulse</div>
      <div className="rail__organization">
        {memberships.length + (known ? 0 : 1) > 1 ? (
          <select
            aria-label="Organization"
            value={organization.id}
            onChange={(event) => switchOrganization(event.target.value)}
          >
            {!known && <option value={organization.id}>{organization.name}</option>}
            {memberships.map((item) => (
              <option
                key={item.organization.id}
                value={item.organization.id}
                disabled={item.organization.status !== 'active'}
              >
                {item.organization.name}
                {item.organization.status !== 'active' && ` (${item.organization.status})`}
              </option>
            ))}
          </select>
        ) : (
          <strong>{organization.name}</strong>
        )}
        <div className="rail__role">
          {role ? humanize(role) : user.roles.map(humanize).join(', ')}
        </div>
      </div>
      <nav aria-label="Main">
        {GROUPS.map((group) => {
          const items = group.items.filter((item) => can(...item.needs))
          return (
            items.length > 0 && (
              <ul key={group.name} aria-label={group.name}>
                {items.map(({ to, label, icon: Icon, count }) => (
                  <li key={to}>
                    <NavLink className="rail__link" to={to} end={to === '/'}>
                      <Icon size={18} aria-hidden />
                      {label}{' '}
                      {count && unread > 0 && (
                        <span className="rail__count">
                          {unread > 99 ? '99+' : unread}
                          <span className="visually-hidden"> unread</span>
                        </span>
                      )}
                    </NavLink>
                  </li>
                ))}
              </ul>
            )
          )
        })}
      </nav>
      <div className="rail__foot">
        <Link className="rail__user" to="/account" title={user.email} style={{ color: 'inherit' }}>
          {user.email}
        </Link>
        <div className="rail__tools">
          <button
            type="button"
            className="rail__tool"
            onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')}
          >
            {theme === 'dark' ? <Sun size={16} aria-hidden /> : <Moon size={16} aria-hidden />}
            {theme === 'dark' ? 'Light' : 'Dark'}
          </button>
          <button type="button" className="rail__tool" onClick={signOut}>
            <LogOut size={16} aria-hidden />
            Sign out
          </button>
        </div>
      </div>
    </div>
  )
}
