import { useState } from 'react'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { SelectFilter } from '@/components/Filters'
import { Page } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { ShipmentLink, VehicleLink } from '@/features/shared/names'
import { MISSING } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { AlertDialog } from './AlertDialog'
import { alertType, alertTypeOptions } from './types'

const REFRESH_MS = 30_000
const UNRESOLVED = 'unresolved'
const ALL = 'all'

/** Opens with what still needs somebody; resolved alerts are one filter away. */
export function AlertsPage() {
  const { format } = useAccess()
  const { values, page, active, update, setPage } = useFilters(['status', 'severity', 'type'])
  const [open, setOpen] = useState<string | null>(null)
  const status = values.status || UNRESOLVED
  const query = {
    page,
    page_size: 25,
    severity: given<Schemas['AlertSeverity']>(values.severity),
    type: given<Schemas['AlertType']>(values.type),
    ...(status === UNRESOLVED
      ? { unresolved_only: true }
      : status === ALL
        ? {}
        : { status: status as Schemas['AlertStatus'] }),
  }
  const alerts = useRead(
    ['alerts', 'list', query],
    (signal) => call(api.GET('/api/v1/alerts', { signal, params: { query } })),
    { keep: true, refetchInterval: REFRESH_MS },
  )
  return (
    <Page title="Alerts">
      <div className="filters">
        <SelectFilter
          label="Status"
          value={status}
          all={null}
          options={[
            { value: UNRESOLVED, label: 'Not resolved' },
            { value: ALL, label: 'All' },
            ...statusOptions('alert'),
          ]}
          onChange={(value) => update({ status: value === UNRESOLVED ? '' : value })}
        />
        <SelectFilter
          label="Severity"
          value={values.severity}
          options={statusOptions('severity')}
          onChange={(severity) => update({ severity })}
        />
        <SelectFilter
          label="Kind"
          value={values.type}
          options={alertTypeOptions}
          onChange={(type) => update({ type })}
        />
      </div>
      <section className="panel" aria-label="Alerts">
        <QueryView query={alerts} lines={8}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No alert matches these filters"
                  action={
                    <Button onClick={() => update({ status: '', severity: '', type: '' })}>
                      Clear filters
                    </Button>
                  }
                />
              ) : (
                <Empty title="Nothing needs attention">
                  Delays, route deviations, long stops and silent vehicles appear here.
                </Empty>
              )
            ) : (
              <>
                <Table
                  caption="Alerts, newest first"
                  rows={data.items}
                  rowKey={(alert) => alert.id}
                  columns={[
                    {
                      header: 'Severity',
                      cell: (alert) => <Status of="severity" value={alert.severity} />,
                    },
                    {
                      header: 'Alert',
                      cell: (alert) => (
                        <button type="button" className="link" onClick={() => setOpen(alert.id)}>
                          {alert.title}
                        </button>
                      ),
                    },
                    { header: 'Kind', cell: (alert) => alertType(alert.type) },
                    {
                      header: 'Status',
                      cell: (alert) => <Status of="alert" value={alert.status} />,
                    },
                    { header: 'Happened', cell: (alert) => format.dateTime(alert.occurred_at) },
                    {
                      header: 'Vehicle',
                      cell: (alert) => <VehicleLink id={alert.vehicle_id} />,
                    },
                    {
                      header: 'Shipment',
                      cell: (alert) =>
                        alert.shipment_id ? <ShipmentLink id={alert.shipment_id} /> : MISSING,
                    },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['alert', 'alerts']} />
              </>
            )
          }
        </QueryView>
      </section>
      {open && <AlertDialog alertId={open} onClose={() => setOpen(null)} />}
    </Page>
  )
}
