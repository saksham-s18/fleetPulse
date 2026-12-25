import { Link } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Bars, StageBar } from '@/charts/Bars'
import { SelectFilter } from '@/components/Filters'
import { Delta, Figure, Figures, RateFigure } from '@/components/Figure'
import { Panel } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Empty, Notice, QueryView } from '@/components/States'
import { Status, statusLabel, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { MapView } from '@/features/map/MapView'
import { ExportButton } from '@/features/reports/ExportButton'
import { counted, duration, humanize, MISSING } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { changeOf, rateChange } from './changes'
import type { usePeriod } from './period'
import { PeriodNote } from './PeriodFilter'
import { DeliveryTrends, FleetTrends } from './trend'

export interface SectionProps {
  state: ReturnType<typeof usePeriod>
}

const PAGE_SIZE = 20
/** The API reuses an answer for a minute; asking more often gains nothing. */
const FRESH = { keep: true, staleTime: 60_000 }
const hours = (value: number | null | undefined) => (value == null ? null : duration(value * 3600))
const minutes = (value: number | null | undefined) => (value == null ? null : duration(value * 60))

const KPI_GROUPS: {
  title: string
  items: {
    key: string
    label: string
    as?: 'rate' | 'km' | 'hours'
    good?: 'up' | 'down'
  }[]
}[] = [
  {
    title: 'Deliveries',
    items: [
      { key: 'shipments_created', label: 'Shipments created' },
      { key: 'shipments_delivered', label: 'Delivered', good: 'up' },
      { key: 'shipments_cancelled', label: 'Cancelled', good: 'down' },
      { key: 'success_rate', label: 'Delivered, not cancelled', as: 'rate', good: 'up' },
      { key: 'on_time_rate', label: 'On time, when delivered', as: 'rate', good: 'up' },
      { key: 'kept_rate', label: 'Deadlines kept', as: 'rate', good: 'up' },
      {
        key: 'average_hours_to_delivery',
        label: 'Creation to delivery',
        as: 'hours',
        good: 'down',
      },
      { key: 'became_delayed', label: 'Became delayed', good: 'down' },
    ],
  },
  {
    title: 'Fleet and drivers',
    items: [
      { key: 'vehicles_used', label: 'Vehicles used', good: 'up' },
      { key: 'active_vehicle_rate', label: 'Used, of those in service', as: 'rate', good: 'up' },
      { key: 'utilization_rate', label: 'Utilization', as: 'rate', good: 'up' },
      { key: 'trips', label: 'Trips' },
      { key: 'distance_km', label: 'Distance', as: 'km' },
      { key: 'operating_hours', label: 'Time on trips', as: 'hours' },
      { key: 'prolonged_stops', label: 'Long stops', good: 'down' },
      { key: 'route_deviations', label: 'Route deviations', good: 'down' },
      { key: 'drivers_with_deliveries', label: 'Drivers with deliveries' },
    ],
  },
]

/** Key figures by name, as both the overview page and this section show them. */
export function KpiFigures({
  kpis,
  only,
}: {
  kpis: Schemas['Overview']['kpis']
  only?: readonly string[]
}) {
  const { format } = useAccess()
  const items = KPI_GROUPS.flatMap((group) => group.items).filter(
    (item) => !only || only.includes(item.key),
  )
  return (
    <Figures>
      {items.map(({ key, label, as, good }) => {
        const change = kpis[key]
        const value = change?.current ?? null
        return (
          <Figure
            key={key}
            label={label}
            value={
              value === null
                ? null
                : as === 'rate'
                  ? format.percent(value)
                  : as === 'km'
                    ? format.distanceKm(value)
                    : as === 'hours'
                      ? hours(value)
                      : format.number(value)
            }
            delta={
              <Delta change={change} rate={as === 'rate'} {...(good ? { goodWhen: good } : {})} />
            }
          />
        )
      })}
    </Figures>
  )
}

export function OverviewSection({ state }: SectionProps) {
  const { period } = state
  const query = { from: period.from, to: period.to }
  const enabled = period.problem === null
  const overview = useRead(
    ['analytics', 'overview', query],
    (signal) => call(api.GET('/api/v1/analytics/overview', { signal, params: { query } })),
    { ...FRESH, enabled },
  )
  const trendQuery = { ...query, interval: period.interval, compare: period.compare }
  const trends = useRead(
    ['analytics', 'trends', trendQuery],
    (signal) =>
      call(api.GET('/api/v1/analytics/trends', { signal, params: { query: trendQuery } })),
    { ...FRESH, enabled },
  )
  return (
    <>
      <QueryView query={overview} lines={8}>
        {(data) => (
          <>
            <PeriodNote period={data.period} generatedAt={data.generated_at} />
            {KPI_GROUPS.map((group) => (
              <Panel key={group.title} title={group.title}>
                <KpiFigures kpis={data.kpis} only={group.items.map((item) => item.key)} />
              </Panel>
            ))}
          </>
        )}
      </QueryView>
      <Panel title="Over time">
        <QueryView query={trends} lines={8}>
          {(data) => (
            <div className="charts">
              <DeliveryTrends
                trend={data.points}
                previous={data.previous}
                interval={period.interval}
              />
              <FleetTrends
                trend={data.points}
                previous={data.previous}
                interval={period.interval}
              />
            </div>
          )}
        </QueryView>
      </Panel>
    </>
  )
}

export function FleetSection({ state }: SectionProps) {
  const { format } = useAccess()
  const { period, search } = state
  const { values, page, update, setPage } = useFilters(['vehicle_status', 'sort'])
  const query = {
    from: period.from,
    to: period.to,
    compare: period.compare,
    vehicle_status: given<Schemas['VehicleStatus']>(values.vehicle_status),
    sort: values.sort || '-utilization',
    page,
    page_size: PAGE_SIZE,
  }
  const fleet = useRead(
    ['analytics', 'fleet', query],
    (signal) => call(api.GET('/api/v1/analytics/fleet', { signal, params: { query } })),
    { ...FRESH, enabled: period.problem === null },
  )
  return (
    <>
      <div className="filters">
        <SelectFilter
          label="Vehicle status now"
          value={values.vehicle_status}
          options={statusOptions('vehicle')}
          onChange={(vehicle_status) => update({ vehicle_status })}
        />
        <ExportButton
          report="fleet_utilization"
          period={period}
          filters={{ vehicle_status: values.vehicle_status }}
        />
      </div>
      <QueryView query={fleet} lines={10}>
        {({ current, previous, vehicles, now, ...data }) => (
          <>
            <PeriodNote period={data.period} generatedAt={data.generated_at} />
            <FleetFigures current={current} previous={previous} compare={period.compare} />
            {current.trips_unfinished > 0 && (
              <Notice>
                {counted(
                  current.trips_unfinished,
                  'trip is still under way or its end was not recorded. It is',
                  'trips are still under way or their end was not recorded. They are',
                )}{' '}
                not part of distance and hours.
              </Notice>
            )}
            <Panel title="Vehicles now" note={`As of ${format.time(now.as_of)}.`}>
              <VehicleStates states={now.states} />
            </Panel>
            <Panel title="By vehicle" flush>
              {vehicles.items.length === 0 ? (
                <Empty title="No vehicle was in service in this period" />
              ) : (
                <>
                  <Table
                    caption="Use by vehicle"
                    rows={vehicles.items}
                    rowKey={(row) => row.vehicle.id}
                    sort={query.sort}
                    onSort={(sort) => update({ sort })}
                    columns={[
                      {
                        header: 'Vehicle',
                        sort: 'registration',
                        cell: ({ vehicle }) => (
                          <Plate
                            registration={vehicle.registration_number}
                            to={`/analytics/vehicles/${vehicle.id}${search}`}
                          />
                        ),
                      },
                      { header: 'Type', cell: (row) => humanize(row.vehicle.vehicle_type) },
                      {
                        header: 'Trips',
                        sort: 'trips',
                        numeric: true,
                        cell: (row) => format.number(row.trips),
                      },
                      {
                        header: 'Distance',
                        sort: 'distance',
                        numeric: true,
                        cell: (row) => format.distanceKm(row.distance_km),
                      },
                      {
                        header: 'Time on trips',
                        sort: 'operating_hours',
                        numeric: true,
                        cell: (row) => hours(row.operating_hours),
                      },
                      {
                        header: 'Days used',
                        numeric: true,
                        cell: (row) => format.number(row.active_days),
                      },
                      {
                        header: 'Utilization',
                        sort: 'utilization',
                        numeric: true,
                        cell: (row) => format.percent(row.utilization_rate.value),
                      },
                    ]}
                  />
                  <Pager page={vehicles} onPage={setPage} noun={['vehicle', 'vehicles']} />
                </>
              )}
            </Panel>
          </>
        )}
      </QueryView>
    </>
  )
}

export function VehicleStates({ states }: { states: Schemas['FleetNow']['states'] }) {
  const rows = Object.entries(states)
    .filter(([, count]) => count > 0)
    .map(([state, count]) => ({
      name: statusLabel('vehicleState', state as Schemas['VehicleState']),
      value: count,
    }))
    .sort((a, b) => b.value - a.value)
  if (rows.length === 0) return <p className="muted">No vehicles yet.</p>
  return <Bars label="Vehicles by state" rows={rows} />
}

export function FleetFigures({
  current,
  previous,
  compare,
}: {
  current: Schemas['FleetActivity']
  previous: Schemas['FleetActivity'] | null | undefined
  compare: boolean
}) {
  const { format } = useAccess()
  const delta = (pick: (activity: Schemas['FleetActivity']) => number, goodWhen?: 'up' | 'down') =>
    compare && (
      <Delta
        change={changeOf(pick(current), previous ? pick(previous) : null)}
        {...(goodWhen ? { goodWhen } : {})}
      />
    )
  return (
    <Figures>
      <RateFigure
        label="Utilization"
        rate={current.utilization_rate}
        delta={
          compare && (
            <Delta
              rate
              goodWhen="up"
              change={rateChange(current.utilization_rate, previous?.utilization_rate)}
            />
          )
        }
      />
      <Figure
        label="Vehicles used"
        value={
          current.active_vehicle_rate.value === null
            ? null
            : format.percent(current.active_vehicle_rate.value)
        }
        note={`${format.number(current.vehicles_used)} used, ${format.number(current.vehicles_in_service)} in service`}
        delta={
          compare && (
            <Delta
              rate
              goodWhen="up"
              change={rateChange(current.active_vehicle_rate, previous?.active_vehicle_rate)}
            />
          )
        }
      />
      <Figure
        label="Trips"
        value={format.number(current.trips_completed)}
        delta={delta((activity) => activity.trips_completed)}
      />
      <Figure
        label="Distance"
        value={format.distanceKm(current.distance_km)}
        delta={delta((activity) => activity.distance_km)}
      />
      <Figure
        label="Time on trips"
        value={hours(current.operating_hours)}
        note={`${hours(current.stopped_hours) ?? MISSING} of it standing`}
      />
      <Figure
        label="Long stops"
        value={format.number(current.prolonged_stops)}
        delta={delta((activity) => activity.prolonged_stops, 'down')}
      />
    </Figures>
  )
}

export function ShipmentSection({ state: { period } }: SectionProps) {
  const { format } = useAccess()
  const query = { from: period.from, to: period.to, compare: period.compare }
  const shipments = useRead(
    ['analytics', 'shipments', query],
    (signal) => call(api.GET('/api/v1/analytics/shipments', { signal, params: { query } })),
    { ...FRESH, enabled: period.problem === null },
  )
  return (
    <>
      <div className="filters">
        <ExportButton report="shipment_delivery" period={period} />
        <ExportButton report="delay_analysis" period={period} />
      </div>
      <QueryView query={shipments} lines={10}>
        {({ current, previous, now, ...data }) => (
          <>
            <PeriodNote period={data.period} generatedAt={data.generated_at} />
            {data.cancellations_without_date > 0 && (
              <Notice>
                {format.number(data.cancellations_without_date)} shipments were cancelled before
                FleetPulse recorded when. They are in no period.
              </Notice>
            )}
            <OutcomeFigures current={current} previous={previous} compare={period.compare} />
            <div className="columns columns--even">
              <Panel title="Open shipments now" note={`As of ${format.time(now.as_of)}.`}>
                <OpenShipments now={now} />
              </Panel>
              <Panel
                title="Deadlines in this period"
                note={`${format.number(current.due.due)} shipments were due.`}
              >
                <Bars
                  label="What became of shipments due in this period"
                  rows={[
                    { name: 'On time', value: current.due.delivered_on_time },
                    { name: 'Late', value: current.due.delivered_late },
                    { name: 'Overdue and open', value: current.due.overdue },
                    { name: 'Not due yet', value: current.due.not_yet_due },
                    { name: 'Cancelled', value: current.due.cancelled },
                  ]}
                />
              </Panel>
              <Panel title="How late" note="Deliveries of this period that had a deadline.">
                {current.delay_distribution.every((band) => band.shipments === 0) ? (
                  <Empty title="Not enough data">
                    No shipment with a deadline was delivered in this period.
                  </Empty>
                ) : (
                  <Bars
                    label="Deliveries by lateness"
                    rows={current.delay_distribution.map((band) => ({
                      name: bandName(band),
                      value: band.shipments,
                    }))}
                  />
                )}
              </Panel>
              <Panel
                title="Announced arrival times"
                note={`Announced ${current.eta_accuracy.horizon_minutes} minutes before the delivery, against the real ones.`}
              >
                <EtaFigures accuracy={current.eta_accuracy} />
              </Panel>
            </div>
          </>
        )}
      </QueryView>
    </>
  )
}

function bandName({ from_minutes: from, to_minutes: to }: Schemas['DelayBand']): string {
  if (from === null) return to === null || to <= 0 ? 'On time' : `Up to ${duration(to * 60)} late`
  if (to === null) return `More than ${duration(from * 60)} late`
  return from <= 0
    ? `Up to ${duration(to * 60)} late`
    : `${duration(from * 60)} to ${duration(to * 60)} late`
}

export function OpenShipments({ now }: { now: Schemas['ShipmentsNow'] }) {
  if (now.open === 0) return <p className="muted">No open shipments.</p>
  const delays = Object.entries(now.open_by_delay_status).filter(([, count]) => count > 0)
  return (
    <div className="stack">
      <StageBar
        label="Open shipments by stage"
        parts={(['created', 'assigned', 'in_transit'] as const).map((status) => ({
          name: statusLabel('shipment', status),
          value: now.by_status[status] ?? 0,
        }))}
      />
      {delays.length > 0 && (
        <ul className="legend" aria-label="Open shipments by assessment">
          {delays.map(([status, count]) => (
            <li key={status}>
              <Status of="delay" value={status as Schemas['DelayStatus']} /> {count}
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

export function OutcomeFigures({
  current,
  previous,
  compare,
}: {
  current: Schemas['ShipmentOutcomes']
  previous: Schemas['ShipmentOutcomes'] | null | undefined
  compare: boolean
}) {
  const { format } = useAccess()
  return (
    <Figures>
      <Figure
        label="Delivered"
        value={format.number(current.delivered)}
        note={
          current.delivered_without_deadline > 0 &&
          `${format.number(current.delivered_without_deadline)} of them without a deadline`
        }
        delta={
          compare && (
            <Delta goodWhen="up" change={changeOf(current.delivered, previous?.delivered)} />
          )
        }
      />
      <RateFigure
        label="On time, when delivered"
        rate={current.on_time_rate}
        of="with a deadline"
        delta={
          compare && (
            <Delta
              rate
              goodWhen="up"
              change={rateChange(current.on_time_rate, previous?.on_time_rate)}
            />
          )
        }
      />
      <RateFigure
        label="Deadlines kept"
        rate={current.due.kept_rate}
        of="due"
        delta={
          compare && (
            <Delta
              rate
              goodWhen="up"
              change={rateChange(current.due.kept_rate, previous?.due.kept_rate)}
            />
          )
        }
      />
      <Figure
        label="Creation to delivery, median"
        value={hours(current.hours_to_delivery.median)}
        note={
          current.hours_to_delivery.sample > 0 &&
          `9 of 10 within ${hours(current.hours_to_delivery.p90) ?? MISSING}`
        }
      />
      <Figure
        label="In transit, median"
        value={hours(current.transit_hours.median)}
        note={`Known for ${format.number(current.transit_hours.sample)} deliveries`}
      />
      <Figure
        label="Became delayed"
        value={format.number(current.became_delayed)}
        note={`${format.number(current.became_severely_delayed)} severely`}
        delta={
          compare && (
            <Delta
              goodWhen="down"
              change={changeOf(current.became_delayed, previous?.became_delayed)}
            />
          )
        }
      />
    </Figures>
  )
}

function EtaFigures({ accuracy }: { accuracy: Schemas['EtaAccuracy'] }) {
  const { absolute_error_minutes: error, bias_minutes: bias } = accuracy
  return (
    <Figures>
      <RateFigure label="Within 15 minutes" rate={accuracy.within_15_minutes} of="deliveries" />
      <RateFigure label="Within 30 minutes" rate={accuracy.within_30_minutes} of="deliveries" />
      <Figure
        label="Typical error"
        value={minutes(error.median)}
        note={
          bias !== null &&
          (Math.abs(bias) < 1
            ? 'As often early as late'
            : `On average ${minutes(Math.abs(bias)) ?? ''} ${bias > 0 ? 'later' : 'earlier'} than announced`)
        }
      />
    </Figures>
  )
}

export function DriverSection({ state }: SectionProps) {
  const { format } = useAccess()
  const { period, search } = state
  const { values, page, update, setPage } = useFilters(['sort'])
  const query = {
    from: period.from,
    to: period.to,
    compare: period.compare,
    sort: values.sort || '-deliveries',
    page,
    page_size: PAGE_SIZE,
  }
  const drivers = useRead(
    ['analytics', 'drivers', query],
    (signal) => call(api.GET('/api/v1/analytics/drivers', { signal, params: { query } })),
    { ...FRESH, enabled: period.problem === null },
  )
  return (
    <>
      <div className="filters">
        <ExportButton report="driver_performance" period={period} />
      </div>
      <QueryView query={drivers} lines={10}>
        {({ current, previous, drivers: rows, now, ...data }) => (
          <>
            <PeriodNote period={data.period} generatedAt={data.generated_at} />
            <DriverFigures current={current} previous={previous} compare={period.compare} />
            <Panel title="Drivers now" note={`As of ${format.time(now.as_of)}.`}>
              <Figures>
                <Figure
                  label="Available"
                  value={format.number(now.available)}
                  note={`Of ${format.number(now.active)} active`}
                />
                <Figure label="On a delivery" value={format.number(now.assigned)} />
                <Figure
                  label="Licences expired"
                  value={format.number(now.licenses.expired ?? 0)}
                  note={`${format.number(now.licenses.expiring ?? 0)} expire soon`}
                />
                <Figure
                  label="Licences without a date"
                  value={format.number(now.licenses.unknown ?? 0)}
                />
              </Figures>
            </Panel>
            <Panel title="By driver" flush>
              {rows.items.length === 0 ? (
                <Empty title="No drivers yet" />
              ) : (
                <>
                  <Table
                    caption="Deliveries by driver"
                    rows={rows.items}
                    rowKey={(row) => row.driver.id}
                    sort={query.sort}
                    onSort={(sort) => update({ sort })}
                    columns={[
                      {
                        header: 'Driver',
                        sort: 'name',
                        cell: ({ driver }) => (
                          <Link to={`/analytics/drivers/${driver.id}${search}`}>
                            {driver.full_name}
                          </Link>
                        ),
                      },
                      {
                        header: 'Deliveries',
                        sort: 'deliveries',
                        numeric: true,
                        cell: (row) => format.number(row.activity.deliveries),
                      },
                      {
                        header: 'On time',
                        sort: 'on_time_rate',
                        numeric: true,
                        cell: ({ activity }) => format.percent(activity.on_time_rate.value),
                      },
                      {
                        header: 'Late by, average',
                        numeric: true,
                        cell: ({ activity }) => minutes(activity.average_minutes_late) ?? MISSING,
                      },
                      {
                        header: 'Distance',
                        sort: 'distance',
                        numeric: true,
                        cell: ({ activity }) => format.distanceKm(activity.distance_km),
                      },
                      {
                        header: 'Licence until',
                        sort: 'license_expires_on',
                        cell: ({ driver }) => format.day(driver.license_expires_on),
                      },
                    ]}
                  />
                  <Pager page={rows} onPage={setPage} noun={['driver', 'drivers']} />
                </>
              )}
            </Panel>
          </>
        )}
      </QueryView>
    </>
  )
}

export function DriverFigures({
  current,
  previous,
  compare,
}: {
  current: Schemas['DriverActivity']
  previous: Schemas['DriverActivity'] | null | undefined
  compare: boolean
}) {
  const { format } = useAccess()
  return (
    <>
      <Figures>
        <Figure
          label="Deliveries"
          value={format.number(current.deliveries)}
          note={`${format.number(current.assignments)} assignments started`}
          delta={
            compare && (
              <Delta goodWhen="up" change={changeOf(current.deliveries, previous?.deliveries)} />
            )
          }
        />
        <RateFigure
          label="On time"
          rate={current.on_time_rate}
          of="deliveries"
          delta={
            compare && (
              <Delta
                rate
                goodWhen="up"
                change={rateChange(current.on_time_rate, previous?.on_time_rate)}
              />
            )
          }
        />
        <Figure
          label="Late by, average"
          value={minutes(current.average_minutes_late)}
          note="Of the late ones"
        />
        <Figure
          label="Distance"
          value={format.distanceKm(current.distance_km)}
          note={counted(current.trips, 'trip', 'trips')}
        />
      </Figures>
      {current.not_attributable > 0 && (
        <Notice>
          {format.number(current.not_attributable)} deliveries do not count for or against being on
          time: they had no deadline, or more than one driver.
        </Notice>
      )}
    </>
  )
}

export function RouteSection({ state }: SectionProps) {
  const { format } = useAccess()
  const { period } = state
  const { values, page, update, setPage } = useFilters(['sort'])
  const query = {
    from: period.from,
    to: period.to,
    compare: period.compare,
    sort: values.sort || '-deliveries',
    page,
    page_size: PAGE_SIZE,
  }
  const routes = useRead(
    ['analytics', 'routes', query],
    (signal) => call(api.GET('/api/v1/analytics/routes', { signal, params: { query } })),
    { ...FRESH, enabled: period.problem === null },
  )
  return (
    <>
      <div className="filters">
        <ExportButton report="route_performance" period={period} />
      </div>
      <QueryView query={routes} lines={10}>
        {({ current, previous, routes: rows, hotspots, ...data }) => (
          <>
            <PeriodNote period={data.period} generatedAt={data.generated_at} />
            <Figures>
              <Figure
                label="Shipments with a planned route"
                value={format.number(current.shipments_planned)}
                note={`${format.number(current.shipments_deviated)} left it`}
              />
              <RateFigure
                label="On time"
                rate={current.on_time_rate}
                of="deliveries"
                delta={
                  period.compare && (
                    <Delta
                      rate
                      goodWhen="up"
                      change={rateChange(current.on_time_rate, previous?.on_time_rate)}
                    />
                  )
                }
              />
              <Figure
                label="Route deviations"
                value={format.number(current.deviations)}
                note={
                  current.largest_deviation_meters !== null &&
                  `Up to ${format.distanceKm(current.largest_deviation_meters / 1000)} away`
                }
                delta={
                  period.compare && (
                    <Delta
                      goodWhen="down"
                      change={changeOf(current.deviations, previous?.deviations)}
                    />
                  )
                }
              />
              <Figure
                label="Trip, average"
                value={hours(current.average_trip_hours)}
                note={
                  current.planned_trip_hours !== null &&
                  `Planned: ${hours(current.planned_trip_hours) ?? MISSING}`
                }
              />
            </Figures>
            <Panel title="By route" flush>
              {rows.items.length === 0 ? (
                <Empty title="No planned routes yet">
                  Choose a route on a shipment to compare plan and reality here.
                </Empty>
              ) : (
                <>
                  <Table
                    caption="Performance by route"
                    rows={rows.items}
                    rowKey={(row) => row.route.id}
                    sort={query.sort}
                    onSort={(sort) => update({ sort })}
                    columns={[
                      { header: 'Route', sort: 'name', cell: ({ route }) => route.name },
                      {
                        header: 'Deliveries',
                        sort: 'deliveries',
                        numeric: true,
                        cell: ({ activity }) => format.number(activity.deliveries),
                      },
                      {
                        header: 'On time',
                        sort: 'on_time_rate',
                        numeric: true,
                        cell: ({ activity }) => format.percent(activity.on_time_rate.value),
                      },
                      {
                        header: 'Late by, average',
                        sort: 'average_minutes_late',
                        numeric: true,
                        cell: ({ activity }) => minutes(activity.average_minutes_late) ?? MISSING,
                      },
                      {
                        header: 'Deviations',
                        sort: 'deviations',
                        numeric: true,
                        cell: ({ activity }) => format.number(activity.deviations),
                      },
                      {
                        header: 'Trip, planned',
                        numeric: true,
                        cell: ({ activity }) => hours(activity.planned_trip_hours) ?? MISSING,
                      },
                      {
                        header: 'Trip, average',
                        numeric: true,
                        cell: ({ activity }) => hours(activity.average_trip_hours) ?? MISSING,
                      },
                    ]}
                  />
                  <Pager page={rows} onPage={setPage} noun={['route', 'routes']} />
                </>
              )}
            </Panel>
            <Hotspots hotspots={hotspots} />
          </>
        )}
      </QueryView>
    </>
  )
}

const HOTSPOT = { prolonged_stop: 'long stops', route_deviation: 'route deviations' } as const
const ON_MAP = 8

function Hotspots({ hotspots }: { hotspots: Schemas['RouteAnalytics']['hotspots'] }) {
  const { format } = useAccess()
  const describe = (spot: Schemas['Hotspot']) =>
    `${format.number(spot.count)} ${HOTSPOT[spot.kind]}`
  return (
    <Panel title="Where it happens" note="Places with repeated long stops or deviations." flush>
      {hotspots.length === 0 ? (
        <Empty title="No place stands out in this period" />
      ) : (
        <>
          <MapView
            inline
            label="Map of places with repeated stops or deviations"
            places={hotspots.slice(0, ON_MAP).map((spot) => ({
              position: [spot.latitude, spot.longitude],
              label: describe(spot),
            }))}
          />
          <Table
            caption="Places with repeated stops or deviations"
            rows={hotspots}
            rowKey={(spot) => `${spot.kind}-${spot.latitude}-${spot.longitude}`}
            columns={[
              {
                header: 'Place',
                cell: (spot) => `${spot.latitude.toFixed(3)}, ${spot.longitude.toFixed(3)}`,
              },
              { header: 'What', cell: describe },
              { header: 'Vehicles', numeric: true, cell: (spot) => format.number(spot.vehicles) },
            ]}
          />
        </>
      )}
    </Panel>
  )
}
