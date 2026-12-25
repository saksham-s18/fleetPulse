import { KeyRound } from 'lucide-react'
import { useState } from 'react'
import { api, call } from '@/api/client'
import { useIdempotencyKey } from '@/api/idempotency'
import { useChange, useRead } from '@/api/queries'
import type { Device, Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { EntityForm } from '@/components/Form'
import { Panel } from '@/components/Page'
import { Empty, Notice, QueryView } from '@/components/States'
import { Status } from '@/components/Status'
import { Table } from '@/components/Table'

type Credential = Schemas['DeviceCredentialRead']
type Issued = Schemas['DeviceCredentialIssued']
type Open = { kind: 'issue' } | { kind: 'rotate' | 'revoke'; credential: Credential }

const LABEL = { name: 'label', label: 'Label', maxLength: 100 } as const
const DAYS = {
  name: 'expires_in_days',
  label: 'Valid for days',
  kind: 'number',
  min: 1,
  step: 1,
  hint: 'Empty: the usual time of this installation',
} as const

export function CredentialsPanel({ device }: { device: Device }) {
  const { can, format } = useAccess()
  const [open, setOpen] = useState<Open | null>(null)
  // Kept in memory for this dialog only: the API shows a token once.
  const [issued, setIssued] = useState<Issued | null>(null)
  const close = () => setOpen(null)
  const keyFor = useIdempotencyKey()
  const credentials = useRead(['devices', device.id, 'credentials'], (signal) =>
    call(
      api.GET('/api/v1/devices/{device_id}/credentials', {
        signal,
        params: { path: { device_id: device.id } },
      }),
    ),
  )
  const issue = useChange((body: Schemas['DeviceCredentialIssue']) =>
    call(
      api.POST('/api/v1/devices/{device_id}/credentials', {
        params: { path: { device_id: device.id }, header: keyFor(body) },
        body,
      }),
    ),
  )
  const rotate = useChange(
    ({ id, body }: { id: string; body: Schemas['DeviceCredentialRotate'] }) =>
      call(
        api.POST('/api/v1/device-credentials/{credential_id}/rotate', {
          params: { path: { credential_id: id } },
          body,
        }),
      ),
  )
  const revoke = useChange(
    ({ id, reason }: { id: string; reason: string }) =>
      call(
        api.POST('/api/v1/device-credentials/{credential_id}/revoke', {
          params: { path: { credential_id: id } },
          body: { reason },
        }),
      ),
    'Credential revoked',
  )

  const manage = can('device_credential:manage')
  const usable = manage && device.status === 'active' && device.vehicle_id !== null
  return (
    <Panel
      title="Credentials"
      note="A device proves with its credential that it may report for its vehicle."
      flush
      actions={
        usable && (
          <Button look="primary" onClick={() => setOpen({ kind: 'issue' })}>
            <KeyRound size={16} aria-hidden />
            Issue credential
          </Button>
        )
      }
    >
      <QueryView query={credentials}>
        {(data) =>
          data.length === 0 ? (
            <Empty title="No credentials yet">
              {device.vehicle_id === null
                ? 'Put the device in a vehicle first: a credential is for one device in one vehicle.'
                : 'Without one, this device cannot report positions.'}
            </Empty>
          ) : (
            <Table
              caption="Credentials"
              rows={data}
              rowKey={(credential) => credential.id}
              columns={[
                {
                  header: 'Key',
                  cell: (credential) => (
                    <>
                      <code>{credential.key_id}</code>
                      {credential.label && <div className="muted">{credential.label}</div>}
                    </>
                  ),
                },
                {
                  header: 'Status',
                  cell: (credential) => <Status of="credential" value={credential.status} />,
                },
                { header: 'Valid until', cell: (item) => format.dateTime(item.expires_at) },
                {
                  header: 'Last used',
                  cell: (item) =>
                    item.last_used_at ? format.dateTime(item.last_used_at) : 'Never',
                },
                {
                  header: '',
                  cell: (credential) =>
                    manage && (
                      <span className="actions">
                        {credential.status === 'active' && (
                          <Button small onClick={() => setOpen({ kind: 'rotate', credential })}>
                            Replace
                          </Button>
                        )}
                        {(credential.status === 'active' || credential.status === 'rotating') && (
                          <Button small onClick={() => setOpen({ kind: 'revoke', credential })}>
                            Revoke
                          </Button>
                        )}
                      </span>
                    ),
                },
              ]}
            />
          )
        }
      </QueryView>

      {open?.kind === 'issue' && (
        <Dialog title="Issue credential" onClose={close}>
          <EntityForm
            groups={[{ fields: [LABEL, DAYS] }]}
            action="Issue credential"
            onCancel={close}
            onSubmit={async (values) => {
              setIssued(await issue.mutateAsync(credentialBody(values)))
              close()
            }}
          />
        </Dialog>
      )}
      {open?.kind === 'rotate' && (
        <Dialog title={`Replace ${open.credential.key_id}`} onClose={close}>
          <p>You get a new credential. The old one goes on working for the time you choose here.</p>
          <EntityForm
            groups={[
              {
                fields: [
                  {
                    name: 'grace_minutes',
                    label: 'Old one works for minutes',
                    kind: 'number',
                    required: true,
                    min: 0,
                    step: 1,
                    hint: '0: it stops at once',
                  },
                  LABEL,
                  DAYS,
                ],
              },
            ]}
            initial={{ grace_minutes: '60', label: open.credential.label ?? '' }}
            action="Replace credential"
            onCancel={close}
            onSubmit={async ({ grace_minutes, ...values }) => {
              setIssued(
                await rotate.mutateAsync({
                  id: open.credential.id,
                  body: { ...credentialBody(values), grace_seconds: Number(grace_minutes) * 60 },
                }),
              )
              close()
            }}
          />
        </Dialog>
      )}
      {open?.kind === 'revoke' && (
        <ConfirmDialog
          title={`Revoke ${open.credential.key_id}?`}
          action="Revoke credential"
          danger
          reason={{ label: 'Reason', required: true, maxLength: 200 }}
          onConfirm={(reason) => revoke.mutateAsync({ id: open.credential.id, reason })}
          onClose={close}
        >
          It stops working at once and cannot be restored. Without another valid credential the
          vehicle no longer reports its position.
        </ConfirmDialog>
      )}
      {issued && <IssuedToken issued={issued} onClose={() => setIssued(null)} />}
    </Panel>
  )
}

function credentialBody(values: { label: string; expires_in_days: string }) {
  return {
    ...(values.label ? { label: values.label } : {}),
    ...(values.expires_in_days ? { expires_in_days: Number(values.expires_in_days) } : {}),
  }
}

function IssuedToken({ issued, onClose }: { issued: Issued; onClose: () => void }) {
  const { format } = useAccess()
  const [copied, setCopied] = useState(false)
  return (
    <Dialog title="Copy the credential now" onClose={onClose}>
      <Notice tone="warning">
        This is the only time it is shown. Enter it in the device; if it is lost, issue a new one.
      </Notice>
      <code className="secret">{issued.token}</code>
      <p className="muted">Valid until {format.dateTime(issued.expires_at)}</p>
      <div className="dialog__actions">
        <Button
          onClick={() =>
            void navigator.clipboard.writeText(issued.token).then(() => setCopied(true))
          }
        >
          {copied ? 'Copied' : 'Copy'}
        </Button>
        <Button look="primary" onClick={onClose}>
          Done
        </Button>
      </div>
    </Dialog>
  )
}
