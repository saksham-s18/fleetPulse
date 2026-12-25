import { Plus } from 'lucide-react'
import { useState } from 'react'
import { api, call } from '@/api/client'
import { useIdempotencyKey } from '@/api/idempotency'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { SelectFilter } from '@/components/Filters'
import { EntityForm } from '@/components/Form'
import { Panel } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { MISSING } from '@/lib/format'
import { given } from '@/lib/hooks'
import { fromZonedInput } from '@/lib/time'

type Record_ = Schemas['MaintenanceRead']

const KINDS: Record<Schemas['MaintenanceKind'], string> = {
  inspection: 'Inspection',
  service: 'Service',
  repair: 'Repair',
  other: 'Other',
}

export function MaintenancePanel({ vehicle }: { vehicle: Schemas['VehicleRead'] }) {
  const { can, format } = useAccess()
  const [page, setPage] = useState(1)
  const [status, setStatus] = useState('')
  const [open, setOpen] = useState<
    { kind: 'schedule' } | { kind: 'cancel' | 'complete'; record: Record_ } | null
  >(null)
  const close = () => setOpen(null)
  const query = {
    page,
    page_size: 20,
    status: given<Schemas['MaintenanceStatus']>(status),
  }
  const records = useRead(
    ['vehicles', vehicle.id, 'maintenance', query],
    (signal) =>
      call(
        api.GET('/api/v1/vehicles/{vehicle_id}/maintenance', {
          signal,
          params: { path: { vehicle_id: vehicle.id }, query },
        }),
      ),
    { keep: true },
  )
  const start = useCommand(
    (record: Record_) =>
      call(
        api.POST('/api/v1/maintenance/{maintenance_id}/start', {
          params: { path: { maintenance_id: record.id } },
        }),
      ),
    'Maintenance started. The vehicle cannot be assigned until it is done.',
  )
  const finish = useChange(
    ({ kind, record, notes }: { kind: 'cancel' | 'complete'; record: Record_; notes: string }) => {
      const options = {
        params: { path: { maintenance_id: record.id } },
        body: notes ? { notes } : {},
      }
      return call(
        kind === 'cancel'
          ? api.POST('/api/v1/maintenance/{maintenance_id}/cancel', options)
          : api.POST('/api/v1/maintenance/{maintenance_id}/complete', options),
      )
    },
    (record) => (record.status === 'completed' ? 'Maintenance completed' : 'Maintenance cancelled'),
  )
  const write = can('vehicle:write')
  return (
    <Panel
      title="Maintenance"
      flush
      actions={
        <>
          <SelectFilter
            label="Status"
            value={status}
            options={statusOptions('maintenance')}
            onChange={(value) => {
              setStatus(value)
              setPage(1)
            }}
          />
          {write && (
            <Button look="primary" onClick={() => setOpen({ kind: 'schedule' })}>
              <Plus size={18} aria-hidden />
              Schedule maintenance
            </Button>
          )}
        </>
      }
    >
      <QueryView query={records}>
        {(data) =>
          data.items.length === 0 ? (
            <Empty title={status ? 'No maintenance with this status' : 'No maintenance recorded'} />
          ) : (
            <>
              <Table
                caption="Maintenance"
                rows={data.items}
                rowKey={(record) => record.id}
                columns={[
                  {
                    header: 'What',
                    cell: (record) => (
                      <>
                        {record.title}
                        {record.notes && <div className="muted">{record.notes}</div>}
                      </>
                    ),
                  },
                  { header: 'Kind', cell: (record) => KINDS[record.kind] },
                  {
                    header: 'Status',
                    cell: (record) => <Status of="maintenance" value={record.status} />,
                  },
                  {
                    header: 'Scheduled',
                    cell: (record) =>
                      record.scheduled_for ? format.dateTime(record.scheduled_for) : 'No date',
                  },
                  {
                    header: 'Finished',
                    cell: (record) =>
                      record.finished_at ? format.dateTime(record.finished_at) : MISSING,
                  },
                  ...(write
                    ? [
                        {
                          header: '',
                          cell: (record: Record_) => (
                            <span className="actions">
                              {record.status === 'scheduled' && (
                                <Button
                                  small
                                  disabled={start.busy}
                                  onClick={() => start.run(record)}
                                >
                                  Start
                                </Button>
                              )}
                              {record.status === 'in_progress' && (
                                <Button small onClick={() => setOpen({ kind: 'complete', record })}>
                                  Complete
                                </Button>
                              )}
                              {(record.status === 'scheduled' ||
                                record.status === 'in_progress') && (
                                <Button small onClick={() => setOpen({ kind: 'cancel', record })}>
                                  Cancel
                                </Button>
                              )}
                            </span>
                          ),
                        },
                      ]
                    : []),
                ]}
              />
              <Pager page={data} onPage={setPage} noun={['record', 'records']} />
            </>
          )
        }
      </QueryView>
      {open?.kind === 'schedule' && <Schedule vehicle={vehicle} onClose={close} />}
      {(open?.kind === 'cancel' || open?.kind === 'complete') && (
        <ConfirmDialog
          title={
            open.kind === 'cancel'
              ? `Cancel “${open.record.title}”?`
              : `Complete “${open.record.title}”?`
          }
          action={open.kind === 'cancel' ? 'Cancel maintenance' : 'Complete maintenance'}
          danger={open.kind === 'cancel'}
          reason={{ label: 'Notes', required: false, maxLength: 1000 }}
          onConfirm={(notes) => finish.mutateAsync({ kind: open.kind, record: open.record, notes })}
          onClose={close}
        >
          {open.record.status === 'in_progress'
            ? 'The vehicle becomes available again. Notes you enter replace the existing ones.'
            : 'The record is kept as cancelled.'}
        </ConfirmDialog>
      )}
    </Panel>
  )
}

function Schedule({ vehicle, onClose }: { vehicle: Schemas['VehicleRead']; onClose: () => void }) {
  const { settings } = useAccess()
  const keyFor = useIdempotencyKey()
  const schedule = useChange(
    (body: Schemas['MaintenanceCreate']) =>
      call(
        api.POST('/api/v1/vehicles/{vehicle_id}/maintenance', {
          params: { path: { vehicle_id: vehicle.id }, header: keyFor(body) },
          body,
        }),
      ),
    'Maintenance scheduled',
  )
  return (
    <Dialog title={`Maintenance for ${vehicle.registration_number}`} onClose={onClose}>
      <EntityForm
        groups={[
          {
            fields: [
              {
                name: 'title',
                label: 'What is to be done',
                required: true,
                maxLength: 200,
                wide: true,
              },
              {
                name: 'kind',
                label: 'Kind',
                kind: 'select',
                required: true,
                options: Object.entries(KINDS).map(([value, label]) => ({ value, label })),
              },
              {
                name: 'scheduled_for',
                label: 'When',
                kind: 'datetime',
                hint: `Time in ${settings.timezone}. With a date, managers are reminded.`,
              },
              { name: 'notes', label: 'Notes', kind: 'textarea', maxLength: 1000 },
            ],
          },
        ]}
        action="Schedule maintenance"
        onCancel={onClose}
        onSubmit={async (values) => {
          await schedule.mutateAsync({
            title: values.title,
            kind: values.kind as Schemas['MaintenanceKind'],
            ...(values.notes ? { notes: values.notes } : {}),
            ...(values.scheduled_for
              ? { scheduled_for: fromZonedInput(values.scheduled_for, settings.timezone) }
              : {}),
          })
          onClose()
        }}
      />
    </Dialog>
  )
}
