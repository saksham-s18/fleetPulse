import { useState } from 'react'
import { api, call } from '@/api/client'
import { useChange, useRead } from '@/api/queries'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { Dialog } from '@/components/Dialog'
import { EntityForm } from '@/components/Form'
import { Facts } from '@/components/Page'
import { QueryView } from '@/components/States'
import { Status, statusLabel } from '@/components/Status'
import { ShipmentLink, VehicleLink } from '@/features/shared/names'
import { describeAlert } from './describe'
import { alertType } from './types'

type Action = 'acknowledge' | 'resolve'
const PATHS = {
  acknowledge: '/api/v1/alerts/{alert_id}/acknowledge',
  resolve: '/api/v1/alerts/{alert_id}/resolve',
} as const

export function AlertDialog({ alertId, onClose }: { alertId: string; onClose: () => void }) {
  const { can, format } = useAccess()
  const [action, setAction] = useState<Action | null>(null)
  const params = { path: { alert_id: alertId } }
  const detail = useRead(['alerts', alertId], (signal) =>
    call(api.GET('/api/v1/alerts/{alert_id}', { params, signal })),
  )
  const act = useChange(
    ({ action: chosen, note }: { action: Action; note: string }) =>
      call(api.POST(PATHS[chosen], { params, body: note ? { note } : {} })),
    (_, { action: chosen }) => (chosen === 'resolve' ? 'Alert resolved' : 'Alert acknowledged'),
  )
  return (
    <Dialog title={detail.data?.title ?? 'Alert'} onClose={onClose}>
      <QueryView query={detail}>
        {(alert) => (
          <div className="stack">
            <p>{describeAlert(alert, format)}</p>
            <Facts
              facts={[
                ['Severity', <Status key="s" of="severity" value={alert.severity} />],
                ['Status', <Status key="t" of="alert" value={alert.status} />],
                ['Kind', alertType(alert.type)],
                ['Happened', format.dateTime(alert.occurred_at)],
                ['Vehicle', <VehicleLink key="v" id={alert.vehicle_id} />],
                [
                  'Shipment',
                  alert.shipment_id ? <ShipmentLink key="p" id={alert.shipment_id} /> : 'None',
                ],
              ]}
            />
            <div>
              <h3>History</h3>
              <ol className="steps">
                {alert.history.map((step) => (
                  <li key={`${step.to_status}-${step.created_at}`}>
                    <strong>{statusLabel('alert', step.to_status)}</strong> by {step.actor}
                    <time className="steps__time" dateTime={step.created_at}>
                      {format.dateTime(step.created_at)}
                    </time>
                    {step.note && <p>{step.note}</p>}
                  </li>
                ))}
              </ol>
            </div>
            {action ? (
              <EntityForm
                key={action}
                groups={[
                  { fields: [{ name: 'note', label: 'Note', kind: 'textarea', maxLength: 500 }] },
                ]}
                action={action === 'resolve' ? 'Resolve alert' : 'Acknowledge alert'}
                onCancel={() => setAction(null)}
                onSubmit={async ({ note }) => {
                  await act.mutateAsync({ action, note: note.trim() })
                  setAction(null)
                }}
              />
            ) : (
              alert.status !== 'resolved' && (
                <div className="dialog__actions">
                  {alert.status === 'open' && can('alert:acknowledge') && (
                    <Button onClick={() => setAction('acknowledge')}>Acknowledge</Button>
                  )}
                  {can('alert:resolve') && (
                    <Button look="primary" onClick={() => setAction('resolve')}>
                      Resolve
                    </Button>
                  )}
                </div>
              )
            )}
          </div>
        )}
      </QueryView>
    </Dialog>
  )
}
