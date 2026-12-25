import { useState } from 'react'
import type { Alert } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { Status, StatusIcon } from '@/components/Status'
import { ShipmentLink, VehicleLink } from '@/features/shared/names'
import { AlertDialog } from './AlertDialog'
import { describeAlert } from './describe'

/** Alerts as a list to read and act on, for places with little room. */
export function AlertFeed({ alerts }: { alerts: readonly Alert[] }) {
  const { format } = useAccess()
  const [open, setOpen] = useState<string | null>(null)
  return (
    <>
      <ul className="feed">
        {alerts.map((alert) => (
          <li key={alert.id}>
            <span className="feed__icon">
              <StatusIcon of="severity" value={alert.severity} />
            </span>
            <span className="feed__title">{alert.title}</span>
            <time className="feed__meta" dateTime={alert.occurred_at}>
              {format.shortDateTime(alert.occurred_at)}
            </time>
            <span className="feed__text">{describeAlert(alert, format)}</span>
            <span className="feed__actions">
              <VehicleLink id={alert.vehicle_id} />
              {alert.shipment_id && <ShipmentLink id={alert.shipment_id} />}
              {alert.status !== 'open' && <Status of="alert" value={alert.status} />}
              <Button small onClick={() => setOpen(alert.id)}>
                {alert.status === 'resolved' ? 'Show' : 'Review'}
                <span className="visually-hidden"> {alert.title}</span>
              </Button>
            </span>
          </li>
        ))}
      </ul>
      {open && <AlertDialog alertId={open} onClose={() => setOpen(null)} />}
    </>
  )
}
