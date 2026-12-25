import { useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { ButtonLink } from '@/components/Button'
import { Figure, Figures } from '@/components/Figure'
import { Facts, Page, Panel } from '@/components/Page'
import { Plate } from '@/components/Plate'
import { Empty, Notice, QueryView } from '@/components/States'
import { Status, statusLabel } from '@/components/Status'
import { lateness } from '@/features/shipments/explain'
import { ExportButton } from '@/features/reports/ExportButton'
import { AssignmentTable } from '@/features/shared/AssignmentTable'
import { counted, duration, MISSING } from '@/lib/format'
import { usePeriod } from './period'
import { PeriodFilter, PeriodNote } from './PeriodFilter'
import { DriverFigures, FleetFigures, OutcomeFigures } from './sections'
import { DeliveryTrends, FleetTrends } from './trend'

const FRESH = { keep: true, staleTime: 60_000 }

export function VehicleReportPage() {
  const { vehicleId = '' } = useParams()
  const { format } = useAccess()
  const state = usePeriod()
  const { period, search } = state
  const { from, to, compare, interval } = period
  const query = { from, to, compare, interval }
  const report = useRead(
    ['analytics', 'vehicle', vehicleId, query],
    (signal) =>
      call(
        api.GET('/api/v1/analytics/vehicles/{vehicle_id}', {
          signal,
          params: { path: { vehicle_id: vehicleId }, query },
        }),
      ),
    { ...FRESH, enabled: period.problem === null },
  )
  const vehicle = report.data?.vehicle
  return (
    <Page
      title={vehicle ? `Figures of ${vehicle.registration_number}` : 'Vehicle figures'}
      heading={
        vehicle && (
          <h1>
            <Plate registration={vehicle.registration_number} large />
          </h1>
        )
      }
      note={
        report.data && (
          <>
            <Status of="vehicleState" value={report.data.state} /> Last position:{' '}
            {report.data.last_position_at ? format.dateTime(report.data.last_position_at) : 'never'}
          </>
        )
      }
      back={{ to: `/analytics/fleet${search}`, label: 'Fleet analytics' }}
      actions={
        <>
          <ButtonLink to={`/vehicles/${vehicleId}`}>Open vehicle</ButtonLink>
          <ExportButton
            report="fleet_utilization"
            period={period}
            filters={{ vehicle_id: vehicleId }}
          />
        </>
      }
    >
      <PeriodFilter state={state} grouped />
      <QueryView query={report} lines={10}>
        {(data) => (
          <>
            <PeriodNote period={data.period} generatedAt={data.generated_at} />
            <Panel title="Use">
              <FleetFigures current={data.current} previous={data.previous} compare={compare} />
            </Panel>
            <Panel title="Deliveries">
              <OutcomeFigures current={data.deliveries} previous={null} compare={false} />
            </Panel>
            <Panel title="Over time">
              <div className="charts">
                <FleetTrends trend={data.trend} interval={interval} />
                <DeliveryTrends trend={data.trend} interval={interval} />
              </div>
            </Panel>
          </>
        )}
      </QueryView>
    </Page>
  )
}

export function DriverReportPage() {
  const { driverId = '' } = useParams()
  const { format } = useAccess()
  const state = usePeriod()
  const { period, search } = state
  const { from, to, compare, interval } = period
  const query = { from, to, compare, interval }
  const report = useRead(
    ['analytics', 'driver', driverId, query],
    (signal) =>
      call(
        api.GET('/api/v1/analytics/drivers/{driver_id}', {
          signal,
          params: { path: { driver_id: driverId }, query },
        }),
      ),
    { ...FRESH, enabled: period.problem === null },
  )
  const driver = report.data?.driver
  return (
    <Page
      title={driver ? `Figures of ${driver.full_name}` : 'Driver figures'}
      note={
        report.data &&
        `${report.data.is_assigned ? 'On a delivery now' : statusLabel('availability', report.data.driver.availability)}. Licence valid until ${format.day(report.data.driver.license_expires_on)}.`
      }
      back={{ to: `/analytics/drivers${search}`, label: 'Driver analytics' }}
      actions={
        <>
          <ButtonLink to={`/drivers/${driverId}`}>Open driver</ButtonLink>
          <ExportButton
            report="driver_performance"
            period={period}
            filters={{ driver_id: driverId }}
          />
        </>
      }
    >
      <PeriodFilter state={state} grouped />
      <QueryView query={report} lines={10}>
        {(data) => (
          <>
            <PeriodNote period={data.period} generatedAt={data.generated_at} />
            <DriverFigures current={data.current} previous={data.previous} compare={compare} />
            <Panel title="Over time">
              <div className="charts">
                <DeliveryTrends trend={data.trend} interval={interval} />
              </div>
            </Panel>
          </>
        )}
      </QueryView>
    </Page>
  )
}

export function ShipmentReportPage() {
  const { shipmentId = '' } = useParams()
  const params = { path: { shipment_id: shipmentId } }
  const report = useRead(['analytics', 'shipment', shipmentId], (signal) =>
    call(api.GET('/api/v1/analytics/shipments/{shipment_id}', { params, signal })),
  )
  const assignments = useRead(['shipments', shipmentId, 'assignments', 'all'], (signal) =>
    call(
      api.GET('/api/v1/shipments/{shipment_id}/assignments', {
        signal,
        params: { ...params, query: { page_size: 100 } },
      }),
    ),
  )
  return (
    <Page
      title={report.data ? `Report of ${report.data.reference}` : 'Shipment report'}
      back={{ to: `/shipments/${shipmentId}`, label: report.data?.reference ?? 'Shipment' }}
    >
      <QueryView query={report} lines={8}>
        {(data) => <ShipmentFigures report={data} />}
      </QueryView>
      <Panel title="Carried by" flush>
        <AssignmentTable
          query={assignments}
          onPage={() => undefined}
          without="shipment"
          empty="This shipment has not been assigned yet"
        />
      </Panel>
    </Page>
  )
}

function ShipmentFigures({ report }: { report: Schemas['ShipmentReport'] }) {
  const { format } = useAccess()
  const hours = (value: number | null) => (value === null ? null : duration(value * 3600))
  const open = report.delivered_at === null && report.status !== 'cancelled'
  return (
    <>
      <Panel title="Result">
        <div className="stack">
          <Facts
            facts={[
              ['Status', <Status key="s" of="shipment" value={report.status} />],
              ['Assessment', <Status key="d" of="delay" value={report.delay_status} />],
              ['Created', format.dateTime(report.created_at)],
              ['Deadline', report.deadline ? format.dateTime(report.deadline) : 'None'],
              ['Delivered', format.dateTime(report.delivered_at)],
              [
                open ? 'Now' : 'Against the deadline',
                lateness(
                  report.minutes_past_deadline === null ? null : report.minutes_past_deadline * 60,
                ) ?? MISSING,
              ],
            ]}
          />
          <Figures>
            <Figure
              label="Creation to delivery"
              value={hours(report.hours_to_delivery)}
              note={
                report.planned_hours !== null && `Planned: ${hours(report.planned_hours) ?? ''}`
              }
            />
            <Figure label="In transit" value={hours(report.transit_hours)} />
            <Figure
              label="Distance"
              value={format.distanceKm(report.distance_km)}
              note={open ? 'Counted once a trip has ended' : counted(report.trips, 'trip', 'trips')}
            />
            <Figure
              label="Stops"
              value={format.number(report.stops)}
              note={`Long ones: ${format.number(report.prolonged_stops)}`}
            />
            <Figure label="Route deviations" value={format.number(report.route_deviations)} />
            <Figure
              label="Announced arrival"
              value={
                report.eta_error_minutes === null
                  ? null
                  : Math.abs(report.eta_error_minutes) < 1
                    ? 'Right'
                    : `${duration(Math.abs(report.eta_error_minutes) * 60)} ${report.eta_error_minutes > 0 ? 'later' : 'earlier'}`
              }
              note={`Changed ${counted(report.eta_updates, 'time', 'times')}`}
            />
          </Figures>
        </div>
      </Panel>
      <Panel title="Steps">
        {!report.history_is_complete && (
          <Notice>
            Some steps happened before FleetPulse recorded them, so this list is not complete.
          </Notice>
        )}
        {report.history.length === 0 ? (
          <Empty title="No change recorded yet" />
        ) : (
          <ol className="steps">
            {report.history.map((step) => (
              <li key={step.changed_at}>
                <strong>
                  {statusLabel('shipment', step.to_status as Schemas['ShipmentStatus'])}
                </strong>
                <time className="steps__time" dateTime={step.changed_at}>
                  {format.dateTime(step.changed_at)}
                </time>
              </li>
            ))}
          </ol>
        )}
      </Panel>
    </>
  )
}
