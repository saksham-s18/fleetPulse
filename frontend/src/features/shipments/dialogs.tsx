import { useState } from 'react'
import { api, call } from '@/api/client'
import { readAll } from '@/api/pages'
import { useChange, useRead } from '@/api/queries'
import type { Shipment } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Dialog } from '@/components/Dialog'
import { EntityForm } from '@/components/Form'
import { Empty, Notice, QueryView } from '@/components/States'
import { DriverPicker, VehiclePicker } from '@/features/shared/pickers'

const ROUTE_PAGES = 5
const ASSIGNMENT_PAGES = 10

interface Props {
  shipment: Shipment
  onClose: () => void
}

export function AssignDialog({ shipment, onClose }: Props) {
  const [vehicle, setVehicle] = useState('')
  const [driver, setDriver] = useState('')
  // Helps to choose; the API has the last word, so a failure here is no obstacle.
  const active = useRead(['assignments', 'active'], (signal) =>
    readAll(
      (page) =>
        call(
          api.GET('/api/v1/assignments', {
            signal,
            params: { query: { page, page_size: 100, active: true } },
          }),
        ),
      ASSIGNMENT_PAGES,
    ),
  )
  const underWay = (who: 'vehicle_id' | 'driver_id') =>
    new Map(active.data?.items.map((item) => [item[who], item.shipment.reference]))
  const assign = useChange(
    () =>
      call(
        api.POST('/api/v1/assignments', {
          body: { shipment_id: shipment.id, vehicle_id: vehicle, driver_id: driver },
        }),
      ),
    ({ vehicle: assigned, driver: person }) =>
      `Assigned to ${assigned.registration_number} and ${person.full_name}`,
  )
  return (
    <Dialog title={`Assign ${shipment.reference}`} onClose={onClose}>
      <EntityForm
        groups={[]}
        action="Assign shipment"
        onCancel={onClose}
        onSubmit={async () => {
          if (!vehicle || !driver) return
          await assign.mutateAsync(undefined)
          onClose()
        }}
      >
        <VehiclePicker value={vehicle} onChange={setVehicle} taken={underWay('vehicle_id')} />
        <DriverPicker value={driver} onChange={setDriver} taken={underWay('driver_id')} licensed />
      </EntityForm>
    </Dialog>
  )
}

export function RouteDialog({
  shipment,
  current,
  onClose,
}: Props & { current: { route_id: string } | null }) {
  const { format } = useAccess()
  const routes = useRead(['routes', 'active'], (signal) =>
    readAll(
      (page) =>
        call(
          api.GET('/api/v1/routes', {
            signal,
            params: { query: { page, page_size: 100, is_active: true } },
          }),
        ),
      ROUTE_PAGES,
    ),
  )
  const assign = useChange(
    (route_id: string) =>
      call(
        api.PUT('/api/v1/shipments/{shipment_id}/route', {
          params: { path: { shipment_id: shipment.id } },
          body: { route_id },
        }),
      ),
    ({ route_name }) => `Planned route is now ${route_name}`,
  )
  return (
    <Dialog title={`Route of ${shipment.reference}`} onClose={onClose}>
      <QueryView query={routes}>
        {({ items, complete }) =>
          items.length === 0 ? (
            <Empty title="No active routes">
              Routes are created through the FleetPulse API. Without one, arrival is estimated from
              the straight line between origin and destination.
            </Empty>
          ) : (
            <>
              {!complete && (
                <Notice tone="warning">Not every route is listed here: there are too many.</Notice>
              )}
              <EntityForm
                groups={[
                  {
                    fields: [
                      {
                        name: 'route_id',
                        label: 'Route',
                        kind: 'select',
                        required: true,
                        wide: true,
                        hint: 'The newest version of the route is used',
                        options: items.map((route) => ({
                          value: route.id,
                          label: route.current
                            ? `${route.name} (${format.distanceKm(route.current.distance_m / 1000)})`
                            : route.name,
                        })),
                      },
                    ],
                  },
                ]}
                initial={{ route_id: current?.route_id ?? '' }}
                action="Use this route"
                onCancel={onClose}
                onSubmit={async ({ route_id }) => {
                  await assign.mutateAsync(route_id)
                  onClose()
                }}
              />
            </>
          )
        }
      </QueryView>
    </Dialog>
  )
}
