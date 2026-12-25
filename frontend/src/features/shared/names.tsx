import { Link } from 'react-router'
import { api, call } from '@/api/client'
import { useRead } from '@/api/queries'
import { useAccess } from '@/auth/access'
import { Plate } from '@/components/Plate'

/** Names change rarely, and the detail pages share this cache. */
const FRESH = { staleTime: 5 * 60_000 }

/** Alerts name records by id only. The name is read once and reused everywhere. */
export function VehicleLink({ id }: { id: string }) {
  const { can } = useAccess()
  const vehicle = useRead(
    ['vehicles', id],
    (signal) =>
      call(
        api.GET('/api/v1/vehicles/{vehicle_id}', { signal, params: { path: { vehicle_id: id } } }),
      ),
    { ...FRESH, enabled: can('vehicle:read') },
  )
  if (!vehicle.data) return <Link to={`/vehicles/${id}`}>Vehicle</Link>
  return <Plate registration={vehicle.data.registration_number} to={`/vehicles/${id}`} />
}

export function ShipmentLink({ id }: { id: string }) {
  const { can } = useAccess()
  const shipment = useRead(
    ['shipments', id],
    (signal) =>
      call(
        api.GET('/api/v1/shipments/{shipment_id}', {
          signal,
          params: { path: { shipment_id: id } },
        }),
      ),
    { ...FRESH, enabled: can('shipment:read') },
  )
  return <Link to={`/shipments/${id}`}>{shipment.data?.reference ?? 'Shipment'}</Link>
}
