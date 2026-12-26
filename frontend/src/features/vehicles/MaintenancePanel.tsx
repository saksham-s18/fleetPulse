import { Plus } from 'lucide-react'
import { useState } from 'react'
import { Link } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { SelectFilter } from '@/components/Filters'
import { Panel } from '@/components/Page'
import { Empty, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { KINDS, useMaintenance, type Work } from '@/features/maintenance/useMaintenance'
import { MISSING } from '@/lib/format'
import { given } from '@/lib/hooks'

export function MaintenancePanel({ vehicle }: { vehicle: Schemas['VehicleRead'] }) {
  const { format } = useAccess()
  const [page, setPage] = useState(1)
  const [status, setStatus] = useState('')
  const { write, actions, schedule, dialogs } = useMaintenance()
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
            <Button look="primary" onClick={() => schedule(vehicle)}>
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
                        <Link to={`/maintenance/record/${record.id}`}>{record.title}</Link>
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
                          cell: (record: Work) => actions(record, vehicle),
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
      {dialogs}
    </Panel>
  )
}
