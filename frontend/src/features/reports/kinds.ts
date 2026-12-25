import type { Permission, Schemas } from '@/api/types'

type Kind = Schemas['ReportKind']

const KINDS: Record<Kind, { label: string; rows: string; needs: Permission[] }> = {
  fleet_utilization: {
    label: 'Fleet utilization',
    rows: 'One row per vehicle',
    needs: ['vehicle:read'],
  },
  driver_performance: {
    label: 'Driver performance',
    rows: 'One row per driver',
    needs: ['driver:read', 'shipment:read'],
  },
  shipment_delivery: {
    label: 'Deliveries',
    rows: 'One row per shipment delivered or cancelled',
    needs: ['shipment:read'],
  },
  delay_analysis: {
    label: 'Delays',
    rows: 'One row per shipment that was late or is overdue',
    needs: ['shipment:read'],
  },
  route_performance: {
    label: 'Route performance',
    rows: 'One row per route',
    needs: ['route:read', 'shipment:read', 'history:read'],
  },
}

export function reportLabel(kind: Kind): string {
  return KINDS[kind].label
}

export function reportNeeds(kind: Kind): Permission[] {
  return ['analytics:read', ...KINDS[kind].needs]
}

export const reportOptions = Object.entries(KINDS).map(([value, { label, rows }]) => ({
  value,
  label,
  rows,
}))
