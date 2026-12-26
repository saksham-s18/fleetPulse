import {
  CircleAlert,
  CircleCheck,
  CircleDashed,
  CircleDot,
  CirclePause,
  CircleQuestionMark,
  CircleSlash,
  CircleX,
  Clock,
  CloudOff,
  Info,
  OctagonAlert,
  TriangleAlert,
  Wrench,
  type LucideIcon,
} from 'lucide-react'
import type { Schemas } from '@/api/types'

export type Tone = 'good' | 'warning' | 'serious' | 'critical' | 'neutral' | 'info'
type Look = readonly [label: string, tone: Tone, icon: LucideIcon]
type Looks<T extends string> = Record<T, Look>

const shipment: Looks<Schemas['ShipmentStatus']> = {
  created: ['Created', 'neutral', CircleDashed],
  assigned: ['Assigned', 'info', CircleDot],
  in_transit: ['In transit', 'info', CircleDot],
  delivered: ['Delivered', 'good', CircleCheck],
  cancelled: ['Cancelled', 'neutral', CircleSlash],
}
const delay: Looks<Schemas['DelayStatus']> = {
  on_time: ['On time', 'good', CircleCheck],
  at_risk: ['At risk', 'warning', TriangleAlert],
  delayed: ['Delayed', 'serious', Clock],
  severely_delayed: ['Severely delayed', 'critical', OctagonAlert],
  delivered: ['Delivered', 'good', CircleCheck],
  unknown: ['Not assessed', 'neutral', CircleQuestionMark],
}
const severity: Looks<Schemas['AlertSeverity']> = {
  info: ['Info', 'info', Info],
  warning: ['Warning', 'warning', TriangleAlert],
  critical: ['Critical', 'critical', OctagonAlert],
}
const alert: Looks<Schemas['AlertStatus']> = {
  open: ['Open', 'serious', CircleAlert],
  acknowledged: ['Acknowledged', 'info', CircleDot],
  resolved: ['Resolved', 'good', CircleCheck],
}
const vehicle: Looks<Schemas['VehicleStatus']> = {
  active: ['Active', 'good', CircleCheck],
  maintenance: ['In maintenance', 'warning', Wrench],
  inactive: ['Deactivated', 'neutral', CircleSlash],
}
const vehicleState: Looks<Schemas['VehicleState']> = {
  moving: ['Moving', 'good', CircleDot],
  stopped_on_delivery: ['Stopped on delivery', 'info', CirclePause],
  idle: ['Idle', 'neutral', CirclePause],
  movement_unknown: ['Movement not assessed', 'neutral', CircleQuestionMark],
  gps_stale: ['GPS out of date', 'warning', CloudOff],
  never_reported: ['Never reported', 'neutral', CircleDashed],
  maintenance: ['In maintenance', 'warning', Wrench],
  out_of_service: ['Deactivated', 'neutral', CircleSlash],
}
const driver: Looks<Schemas['DriverStatus']> = {
  active: ['Active', 'good', CircleCheck],
  inactive: ['Deactivated', 'neutral', CircleSlash],
}
const availability: Looks<Schemas['DriverAvailability']> = {
  available: ['Available', 'good', CircleCheck],
  off_duty: ['Off duty', 'neutral', CirclePause],
  on_leave: ['On leave', 'neutral', CircleSlash],
}
const license: Looks<Schemas['LicenseStatus']> = {
  valid: ['Valid', 'good', CircleCheck],
  expiring: ['Expiring soon', 'warning', TriangleAlert],
  expired: ['Expired', 'critical', OctagonAlert],
  unknown: ['No expiry date', 'neutral', CircleQuestionMark],
}
const device: Looks<Schemas['DeviceStatus']> = {
  active: ['Active', 'good', CircleCheck],
  disabled: ['Disabled', 'warning', CirclePause],
  retired: ['Retired', 'neutral', CircleSlash],
}
const connectivity: Looks<Schemas['Connectivity']> = {
  online: ['Online', 'good', CircleCheck],
  stale: ['Quiet', 'warning', Clock],
  offline: ['Offline', 'critical', CloudOff],
  never_connected: ['Never connected', 'neutral', CircleDashed],
  unbound: ['Not in a vehicle', 'neutral', CircleSlash],
}
const credential: Looks<Schemas['DeviceCredentialStatus']> = {
  active: ['Active', 'good', CircleCheck],
  rotating: ['Being replaced', 'warning', Clock],
  expired: ['Expired', 'neutral', CircleX],
  revoked: ['Revoked', 'neutral', CircleSlash],
}
const maintenance: Looks<Schemas['MaintenanceStatus']> = {
  scheduled: ['Scheduled', 'info', Clock],
  in_progress: ['In progress', 'warning', Wrench],
  completed: ['Completed', 'good', CircleCheck],
  cancelled: ['Cancelled', 'neutral', CircleSlash],
}
const due: Looks<Schemas['MaintenanceDue']> = {
  overdue: ['Overdue', 'critical', OctagonAlert],
  due_soon: ['Due soon', 'warning', Clock],
  later: ['Later', 'info', Clock],
  undated: ['No date', 'neutral', CircleQuestionMark],
}
const membership: Looks<Schemas['MembershipStatus']> = {
  active: ['Active', 'good', CircleCheck],
  deactivated: ['Suspended', 'neutral', CirclePause],
}
const invitation: Looks<Schemas['InvitationStatus']> = {
  pending: ['Waiting', 'info', Clock],
  accepted: ['Accepted', 'good', CircleCheck],
  revoked: ['Revoked', 'neutral', CircleSlash],
  expired: ['Expired', 'warning', CircleX],
}
/** Whether something is in use: geofences and routes. */
const inUse: Looks<'active' | 'paused'> = {
  active: ['Active', 'good', CircleCheck],
  paused: ['Paused', 'neutral', CirclePause],
}
const run: Looks<Schemas['ReportRunStatus']> = {
  pending: ['Waiting', 'neutral', Clock],
  running: ['Running', 'info', CircleDot],
  succeeded: ['Ready', 'good', CircleCheck],
  failed: ['Failed', 'critical', CircleX],
}
/** How current a position on the map is; see `features/map/positions.ts`. */
export type Freshness = 'live' | 'stale' | 'offline' | 'none'
const freshness: Looks<Freshness> = {
  live: ['Live', 'good', CircleDot],
  stale: ['Stale', 'warning', Clock],
  offline: ['Offline', 'critical', CloudOff],
  none: ['No position', 'neutral', CircleDashed],
}

const LOOKS = {
  shipment,
  delay,
  severity,
  alert,
  vehicle,
  vehicleState,
  driver,
  availability,
  license,
  device,
  connectivity,
  credential,
  maintenance,
  due,
  membership,
  invitation,
  inUse,
  run,
  freshness,
}
type Kinds = typeof LOOKS
export type StatusKind = keyof Kinds
type ValueOf<K extends StatusKind> = keyof Kinds[K] & string

function lookOf<K extends StatusKind>(of: K, value: ValueOf<K>): Look {
  return (LOOKS[of] as Record<string, Look>)[value] ?? [value, 'neutral', CircleQuestionMark]
}

export function Status<K extends StatusKind>({ of, value }: { of: K; value: ValueOf<K> }) {
  const [label, tone, Icon] = lookOf(of, value)
  return (
    <span className="status">
      <Icon size={16} aria-hidden className={`tone-${tone}`} />
      {label}
    </span>
  )
}

export function StatusIcon<K extends StatusKind>({ of, value }: { of: K; value: ValueOf<K> }) {
  const [label, tone, Icon] = lookOf(of, value)
  return <Icon size={18} role="img" aria-label={label} className={`tone-${tone}`} />
}

export function statusLabel<K extends StatusKind>(of: K, value: ValueOf<K>): string {
  return lookOf(of, value)[0]
}

/** All values of a status, for a filter. */
export function statusOptions(of: StatusKind) {
  return Object.entries(LOOKS[of] as Record<string, Look>).map(([value, [label]]) => ({
    value,
    label,
  }))
}
