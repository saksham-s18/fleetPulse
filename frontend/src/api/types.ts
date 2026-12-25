import type { components, paths } from './schema'

export type Schemas = components['schemas']
export type Permission = Schemas['Permission']
export type SessionAccess = Schemas['SessionAccess']
export type MyOrganization = Schemas['MyOrganization']
export type Vehicle = Schemas['VehicleRead']
export type Driver = Schemas['DriverRead']
export type Device = Schemas['DeviceRead']
export type Shipment = Schemas['ShipmentRead']
export type Assignment = Schemas['AssignmentRead']
export type Alert = Schemas['AlertRead']
export type Notification = Schemas['NotificationRead']
export type LiveLocation = Schemas['LiveLocationRead']
export type Rate = Schemas['Rate']
export type TrendPoint = Schemas['TrendPoint']

/** The query parameters of a GET endpoint. */
export type QueryOf<P extends keyof paths> = paths[P] extends {
  get: { parameters: { query?: infer Q } }
}
  ? NonNullable<Q>
  : never

/** One page of a list, as every paginated endpoint answers. */
export interface PageOf<T> {
  items: T[]
  total: number
  page: number
  page_size: number
  pages: number
}
