import type { Schemas } from '@/api/types'

const LABELS: Record<Schemas['AlertType'], string> = {
  GEOFENCE_ENTER: 'Entered a geofence',
  GEOFENCE_EXIT: 'Left a geofence',
  VEHICLE_INACTIVE: 'Vehicle silent',
  ROUTE_DEVIATION: 'Off the route',
  SHIPMENT_DELAY: 'Delay',
  PROLONGED_STOP: 'Long stop',
}

export function alertType(type: Schemas['AlertType']): string {
  return LABELS[type]
}

export const alertTypeOptions = Object.entries(LABELS).map(([value, label]) => ({ value, label }))
