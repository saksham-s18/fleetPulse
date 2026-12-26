import { Outlet, type RouteObject } from 'react-router'
import type { ComponentType } from 'react'
import type { Permission } from '@/api/types'
import { Loading } from '@/components/States'
import { Guard, NotFoundPage, RouteFailure } from './Guard'
import { Shell } from './Shell'

/** A page that is loaded when it is first opened, for people who may see it. */
function page(path: string, needs: Permission[], load: () => Promise<ComponentType>): RouteObject {
  return {
    path,
    lazy: async () => {
      const Screen = await load()
      return {
        Component: () => (
          <Guard needs={needs}>
            <Screen />
          </Guard>
        ),
      }
    },
  }
}

const ANALYTICS: Permission[] = ['analytics:read']

export const routes: RouteObject[] = [
  {
    element: <Shell />,
    HydrateFallback: () => <Loading lines={6} />,
    children: [
      {
        element: <Outlet />,
        errorElement: <RouteFailure />,
        children: [
          page(
            '/',
            ['analytics:read', 'vehicle:read', 'shipment:read', 'driver:read', 'route:read'],
            () => import('@/features/overview/OverviewPage').then((m) => m.OverviewPage),
          ),
          page('/map', ['location:read', 'vehicle:read'], () =>
            import('@/features/map/LiveMapPage').then((m) => m.LiveMapPage),
          ),
          page('/shipments', ['shipment:read'], () =>
            import('@/features/shipments/ShipmentsPage').then((m) => m.ShipmentsPage),
          ),
          page('/shipments/:shipmentId/:tab?', ['shipment:read'], () =>
            import('@/features/shipments/ShipmentPage').then((m) => m.ShipmentPage),
          ),
          page('/vehicles', ['vehicle:read'], () =>
            import('@/features/vehicles/VehiclesPage').then((m) => m.VehiclesPage),
          ),
          page('/vehicles/:vehicleId/:tab?', ['vehicle:read'], () =>
            import('@/features/vehicles/VehiclePage').then((m) => m.VehiclePage),
          ),
          page('/drivers', ['driver:read'], () =>
            import('@/features/drivers/DriversPage').then((m) => m.DriversPage),
          ),
          page('/drivers/:driverId/:tab?', ['driver:read'], () =>
            import('@/features/drivers/DriverPage').then((m) => m.DriverPage),
          ),
          page('/devices', ['device:read'], () =>
            import('@/features/devices/DevicesPage').then((m) => m.DevicesPage),
          ),
          page('/devices/:deviceId/:tab?', ['device:read'], () =>
            import('@/features/devices/DevicePage').then((m) => m.DevicePage),
          ),
          page('/maintenance/:view?', ['vehicle:read'], () =>
            import('@/features/maintenance/MaintenancePage').then((m) => m.MaintenancePage),
          ),
          page('/maintenance/record/:maintenanceId', ['vehicle:read'], () =>
            import('@/features/maintenance/RecordPage').then((m) => m.RecordPage),
          ),
          page('/routes', ['route:read'], () =>
            import('@/features/routes/RoutesPage').then((m) => m.RoutesPage),
          ),
          page('/routes/new', ['route:write'], () =>
            import('@/features/routes/RouteEditor').then((m) => m.NewRoutePage),
          ),
          page('/routes/:routeId', ['route:read'], () =>
            import('@/features/routes/RoutePage').then((m) => m.RoutePage),
          ),
          page('/routes/:routeId/edit', ['route:write'], () =>
            import('@/features/routes/RouteEditor').then((m) => m.EditRoutePage),
          ),
          page('/geofences', ['geofence:read'], () =>
            import('@/features/geofences/GeofencesPage').then((m) => m.GeofencesPage),
          ),
          page('/geofences/new', ['geofence:write'], () =>
            import('@/features/geofences/GeofenceEditor').then((m) => m.NewGeofencePage),
          ),
          page('/geofences/:geofenceId', ['geofence:read'], () =>
            import('@/features/geofences/GeofencePage').then((m) => m.GeofencePage),
          ),
          page('/geofences/:geofenceId/edit', ['geofence:write'], () =>
            import('@/features/geofences/GeofenceEditor').then((m) => m.EditGeofencePage),
          ),
          page('/alerts', ['alert:read'], () =>
            import('@/features/alerts/AlertsPage').then((m) => m.AlertsPage),
          ),
          page('/notifications', ['notification:read'], () =>
            import('@/features/notifications/NotificationsPage').then((m) => m.NotificationsPage),
          ),
          page('/notifications/preferences', ['notification:read'], () =>
            import('@/features/notifications/PreferencesPage').then((m) => m.PreferencesPage),
          ),
          page('/analytics/:section?', ANALYTICS, () =>
            import('@/features/analytics/AnalyticsPage').then((m) => m.AnalyticsPage),
          ),
          page(
            '/analytics/vehicles/:vehicleId',
            [...ANALYTICS, 'vehicle:read', 'shipment:read'],
            () => import('@/features/analytics/ReportPages').then((m) => m.VehicleReportPage),
          ),
          page('/analytics/drivers/:driverId', [...ANALYTICS, 'driver:read', 'shipment:read'], () =>
            import('@/features/analytics/ReportPages').then((m) => m.DriverReportPage),
          ),
          page(
            '/analytics/shipments/:shipmentId',
            [...ANALYTICS, 'shipment:read', 'assignment:read'],
            () => import('@/features/analytics/ReportPages').then((m) => m.ShipmentReportPage),
          ),
          page('/reports/:tab?', ANALYTICS, () =>
            import('@/features/reports/ReportsPage').then((m) => m.ReportsPage),
          ),
          page('/organization/:tab?', ['organization:read'], () =>
            import('@/features/organization/OrganizationPage').then((m) => m.OrganizationPage),
          ),
          page('/account', [], () =>
            import('@/features/account/AccountPage').then((m) => m.AccountPage),
          ),
          { path: '*', element: <NotFoundPage /> },
        ],
      },
    ],
  },
]
