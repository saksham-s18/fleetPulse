import type { UseQueryResult } from '@tanstack/react-query'
import { Link } from 'react-router'
import type { Assignment, PageOf } from '@/api/types'
import { useFormat } from '@/auth/access'
import { Plate } from '@/components/Plate'
import { Empty, QueryView } from '@/components/States'
import { Status } from '@/components/Status'
import { Pager, Table, type Column } from '@/components/Table'

type Side = 'shipment' | 'vehicle' | 'driver'

/** Who carried what and when. The column of the page's own record is left out. */
export function AssignmentTable({
  query,
  onPage,
  without,
  empty,
}: {
  query: UseQueryResult<PageOf<Assignment>>
  onPage: (page: number) => void
  without: Side
  empty: string
}) {
  const format = useFormat()
  const columns: (Column<Assignment> & { side?: Side })[] = [
    {
      side: 'shipment',
      header: 'Shipment',
      cell: ({ shipment }) => <Link to={`/shipments/${shipment.id}`}>{shipment.reference}</Link>,
    },
    {
      side: 'vehicle',
      header: 'Vehicle',
      cell: ({ vehicle }) => (
        <Plate registration={vehicle.registration_number} to={`/vehicles/${vehicle.id}`} />
      ),
    },
    {
      side: 'driver',
      header: 'Driver',
      cell: ({ driver }) => <Link to={`/drivers/${driver.id}`}>{driver.full_name}</Link>,
    },
    {
      side: 'shipment',
      header: 'Shipment status',
      cell: ({ shipment }) => <Status of="shipment" value={shipment.status} />,
    },
    { header: 'Assigned', cell: ({ assigned_at }) => format.dateTime(assigned_at) },
    {
      header: 'Ended',
      cell: ({ ended_at }) => (ended_at ? format.dateTime(ended_at) : 'Still active'),
    },
  ]
  return (
    <QueryView query={query}>
      {(page) =>
        page.items.length === 0 ? (
          <Empty title={empty} />
        ) : (
          <>
            <Table
              caption="Assignments"
              rows={page.items}
              rowKey={(assignment) => assignment.id}
              columns={columns.filter((column) => column.side !== without)}
            />
            <Pager page={page} onPage={onPage} noun={['assignment', 'assignments']} />
          </>
        )
      }
    </QueryView>
  )
}
