import { Link } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { ButtonLink } from '@/components/Button'
import { Page, Panel } from '@/components/Page'
import { Empty, OutdatedNotice, QueryView } from '@/components/States'
import { StatusIcon } from '@/components/Status'
import { AlertFeed } from '@/features/alerts/AlertFeed'
import { KpiFigures, OpenShipments, VehicleStates } from '@/features/analytics/sections'
import { onTime, TrendChart, used } from '@/features/analytics/trend'
import { NotificationFeed } from '@/features/notifications/NotificationsPage'
import { counted } from '@/lib/format'
import { addDays, today } from '@/lib/time'

/** The API answers from a cache for a minute, so asking more often gains nothing. */
const FIGURES_REFRESH_MS = 120_000
const ALERTS_REFRESH_MS = 30_000
const WEEKS = 12
const KPIS = [
  'shipments_delivered',
  'on_time_rate',
  'became_delayed',
  'utilization_rate',
  'vehicles_used',
  'distance_km',
]

export function OverviewPage() {
  const { can, format, settings, organization } = useAccess()
  const overview = useRead(
    ['analytics', 'overview', 'now'],
    (signal) => call(api.GET('/api/v1/analytics/overview', { signal })),
    { refetchInterval: FIGURES_REFRESH_MS, staleTime: 60_000 },
  )
  // Whole weeks from a Monday, so that the first point is not a short one.
  const now = today(settings.timezone)
  const weekday = (new Date(`${now}T00:00:00Z`).getUTCDay() + 6) % 7
  const trendQuery = {
    from: addDays(now, -weekday - 7 * (WEEKS - 1)),
    to: now,
    interval: 'week' as const,
  }
  const trends = useRead(
    ['analytics', 'trends', trendQuery],
    (signal) =>
      call(api.GET('/api/v1/analytics/trends', { signal, params: { query: trendQuery } })),
    { refetchInterval: FIGURES_REFRESH_MS, staleTime: 60_000 },
  )
  return (
    <Page
      title="Overview"
      note={
        overview.data
          ? `${organization.name}, as of ${format.time(overview.data.generated_at)}`
          : organization.name
      }
    >
      {overview.isError && overview.data && (
        <OutdatedNotice since={overview.dataUpdatedAt} onRetry={() => void overview.refetch()} />
      )}
      <div className="columns">
        <div className="stack">
          {can('alert:read') && <NeedsAttention />}
          <Panel
            title="Last 30 days"
            note="Against the 30 days before."
            actions={
              <ButtonLink small to="/analytics">
                All figures
              </ButtonLink>
            }
          >
            <QueryView query={overview} lines={4}>
              {(data) => <KpiFigures kpis={data.kpis} only={KPIS} />}
            </QueryView>
          </Panel>
        </div>
        <div className="stack">
          <Panel
            title="Open shipments"
            actions={
              <ButtonLink small to="/shipments">
                All shipments
              </ButtonLink>
            }
          >
            <QueryView query={overview} lines={3}>
              {(data) => <OpenShipments now={data.shipments} />}
            </QueryView>
          </Panel>
          <Panel
            title="Vehicles"
            actions={
              can('location:read') && (
                <ButtonLink small to="/map">
                  Live map
                </ButtonLink>
              )
            }
          >
            <QueryView query={overview} lines={3}>
              {(data) => (
                <div className="stack">
                  <VehicleStates states={data.fleet.states} />
                  <Exceptions overview={data} />
                </div>
              )}
            </QueryView>
          </Panel>
        </div>
      </div>
      <Panel title={`Last ${WEEKS} weeks`}>
        <QueryView query={trends} lines={6}>
          {({ points }) => (
            <div className="charts">
              <TrendChart
                title="On time, of deliveries with a deadline"
                as="percent"
                points={points}
                interval="week"
                lines={[{ name: 'On time', pick: onTime }]}
                empty="No delivery with a deadline yet."
              />
              <TrendChart
                title="Vehicles used, of those in service"
                as="percent"
                points={points}
                interval="week"
                lines={[{ name: 'Used', pick: used }]}
                empty="No vehicle was in service."
              />
            </div>
          )}
        </QueryView>
      </Panel>
      {can('notification:read') && <Recent />}
    </Page>
  )
}

function NeedsAttention() {
  const query = { unresolved_only: true, page_size: 5 }
  const alerts = useRead(
    ['alerts', 'attention'],
    (signal) => call(api.GET('/api/v1/alerts', { signal, params: { query } })),
    { refetchInterval: ALERTS_REFRESH_MS },
  )
  const more = alerts.data ? alerts.data.total - alerts.data.items.length : 0
  return (
    <Panel
      title="Needs attention"
      flush
      actions={
        <ButtonLink small to="/alerts">
          {more > 0 ? `${more} more` : 'All alerts'}
        </ButtonLink>
      }
    >
      <QueryView query={alerts}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title="Nothing needs attention">There are no unresolved alerts.</Empty>
          ) : (
            <AlertFeed alerts={data.items} />
          )
        }
      </QueryView>
    </Panel>
  )
}

/** Counts that call for something, each leading to where it can be done. */
function Exceptions({ overview }: { overview: Schemas['Overview'] }) {
  const { fleet, shipments, drivers } = overview
  const items: {
    count: number
    one: string
    many: string
    to: string
    severity: 'warning' | 'critical'
  }[] = [
    {
      count: shipments.open_past_deadline,
      one: 'open shipment is past its deadline',
      many: 'open shipments are past their deadline',
      to: '/analytics/shipments',
      severity: 'critical',
    },
    {
      count: fleet.maintenance_overdue,
      one: 'maintenance job is overdue',
      many: 'maintenance jobs are overdue',
      to: '/notifications?category=maintenance',
      severity: 'critical',
    },
    {
      count: drivers.licenses.expired ?? 0,
      one: 'active driver has an expired licence',
      many: 'active drivers have an expired licence',
      to: '/drivers?license_status=expired',
      severity: 'critical',
    },
    {
      count: drivers.licenses.expiring ?? 0,
      one: 'driving licence expires soon',
      many: 'driving licences expire soon',
      to: '/drivers?license_status=expiring',
      severity: 'warning',
    },
    {
      count: fleet.gps_stale,
      one: 'vehicle has an outdated position',
      many: 'vehicles have an outdated position',
      to: '/map',
      severity: 'warning',
    },
  ]
  const present = items.filter((item) => item.count > 0)
  if (present.length === 0) return null
  return (
    <ul className="exceptions">
      {present.map(({ count, one, many, to, severity }) => (
        <li key={one} className="status">
          <StatusIcon of="severity" value={severity} />
          <Link to={to}>{counted(count, one, many)}</Link>
        </li>
      ))}
    </ul>
  )
}

function Recent() {
  const query = { page_size: 5 }
  const notifications = useRead(
    ['notifications', 'recent'],
    (signal) => call(api.GET('/api/v1/notifications', { signal, params: { query } })),
    { refetchInterval: FIGURES_REFRESH_MS },
  )
  return (
    <Panel
      title="Recent activity"
      flush
      actions={
        <ButtonLink small to="/notifications">
          All notifications
        </ButtonLink>
      }
    >
      <QueryView query={notifications}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title="Nothing yet">Deliveries, delays and maintenance appear here.</Empty>
          ) : (
            <NotificationFeed notifications={data.items} />
          )
        }
      </QueryView>
    </Panel>
  )
}
