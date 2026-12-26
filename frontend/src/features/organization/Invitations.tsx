import { Plus } from 'lucide-react'
import { useState } from 'react'
import { api, call } from '@/api/client'
import { useIdempotencyKey } from '@/api/idempotency'
import { useChange, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { SelectFilter } from '@/components/Filters'
import { EntityForm, type Field } from '@/components/Form'
import { Panel } from '@/components/Page'
import { Empty, Notice, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { duration, humanize, MISSING } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { RoleGuide } from './Members'
import { roleOptions, useManagedRoles, usePeople, type Role } from './roles'

type Invitation = Schemas['InvitationRead']
type Issued = Schemas['InvitationIssued']
type Open =
  | { kind: 'new' }
  | { kind: 'issued'; issued: Issued }
  | { kind: 'renew' | 'revoke'; invitation: Invitation }

const SEND: Field<'send'> = {
  name: 'send',
  label: 'Also send it by e-mail',
  kind: 'check',
  wide: true,
  hint: 'Only if this installation sends e-mail. You get a link to pass on in any case.',
}

export function Invitations() {
  const { can, organization, format } = useAccess()
  const managed = useManagedRoles()
  const nameOf = usePeople()
  const { values, page, active, update, setPage } = useFilters(['status'])
  const [open, setOpen] = useState<Open | null>(null)
  const close = () => setOpen(null)
  const path = { organization_id: organization.id }
  const query = {
    page,
    page_size: 25,
    status: given<Schemas['InvitationStatus']>(values.status),
  }
  const invitations = useRead(
    ['invitations', query],
    (signal) =>
      call(
        api.GET('/api/v1/organizations/{organization_id}/invitations', {
          signal,
          params: { path, query },
        }),
      ),
    { keep: true },
  )
  const revoke = useChange(
    ({ id }: Invitation) =>
      call(
        api.POST('/api/v1/organizations/{organization_id}/invitations/{invitation_id}/revoke', {
          params: { path: { ...path, invitation_id: id } },
        }),
      ),
    'Invitation revoked',
  )
  const renew = useChange(({ id, send_email }: { id: string; send_email: boolean }) =>
    call(
      api.POST('/api/v1/organizations/{organization_id}/invitations/{invitation_id}/resend', {
        params: { path: { ...path, invitation_id: id } },
        body: { send_email },
      }),
    ),
  )
  const add = can('member:manage') && (
    <Button look="primary" onClick={() => setOpen({ kind: 'new' })}>
      <Plus size={18} aria-hidden />
      Invite somebody
    </Button>
  )

  function actions(invitation: Invitation) {
    const waiting = invitation.status === 'pending' || invitation.status === 'expired'
    if (!waiting || !managed.includes(invitation.role)) return null
    const about = <span className="visually-hidden"> for {invitation.email}</span>
    return (
      <span className="actions">
        <Button small onClick={() => setOpen({ kind: 'renew', invitation })}>
          New link{about}
        </Button>
        <Button small onClick={() => setOpen({ kind: 'revoke', invitation })}>
          Revoke{about}
        </Button>
      </span>
    )
  }

  return (
    <>
      <Panel
        title="Invitations"
        flush
        actions={
          <>
            <SelectFilter
              label="Status"
              value={values.status}
              options={statusOptions('invitation')}
              onChange={(status) => update({ status })}
            />
            {add}
          </>
        }
      >
        <QueryView query={invitations}>
          {(data) =>
            data.items.length === 0 ? (
              <Empty title={active ? 'No invitation with this status' : 'Nobody was invited yet'} />
            ) : (
              <>
                <Table
                  caption="Invitations"
                  rows={data.items}
                  rowKey={(invitation) => invitation.id}
                  columns={[
                    { header: 'E-mail', cell: (invitation) => invitation.email },
                    { header: 'Role', cell: (invitation) => humanize(invitation.role) },
                    {
                      header: 'Status',
                      cell: (invitation) => <Status of="invitation" value={invitation.status} />,
                    },
                    {
                      header: 'Invited by',
                      cell: (invitation) => nameOf(invitation.invited_by_user_id) ?? MISSING,
                    },
                    { header: 'Invited', cell: (item) => format.dateTime(item.created_at) },
                    { header: 'Valid until', cell: (item) => format.dateTime(item.expires_at) },
                    ...(can('member:manage') ? [{ header: '', cell: actions }] : []),
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['invitation', 'invitations']} />
              </>
            )
          }
        </QueryView>
      </Panel>
      {open?.kind === 'new' && (
        <InviteDialog
          managed={managed}
          onIssued={(issued) => setOpen({ kind: 'issued', issued })}
          onClose={close}
        />
      )}
      {open?.kind === 'issued' && <LinkDialog issued={open.issued} onClose={close} />}
      {open?.kind === 'renew' && (
        <Dialog title={`New link for ${open.invitation.email}`} onClose={close}>
          <EntityForm
            groups={[{ fields: [SEND] }]}
            action="Create new link"
            onCancel={close}
            onSubmit={async ({ send }) => {
              const issued = await renew.mutateAsync({
                id: open.invitation.id,
                send_email: send === 'true',
              })
              setOpen({ kind: 'issued', issued })
            }}
          >
            <p>The link they have now stops working.</p>
          </EntityForm>
        </Dialog>
      )}
      {open?.kind === 'revoke' && (
        <ConfirmDialog
          title={`Revoke the invitation for ${open.invitation.email}?`}
          action="Revoke invitation"
          danger
          onConfirm={() => revoke.mutateAsync(open.invitation)}
          onClose={close}
        >
          The link stops working at once. You can invite them again later.
        </ConfirmDialog>
      )}
    </>
  )
}

function InviteDialog({
  managed,
  onIssued,
  onClose,
}: {
  managed: readonly Role[]
  onIssued: (issued: Issued) => void
  onClose: () => void
}) {
  const { organization, settings } = useAccess()
  const keyFor = useIdempotencyKey()
  const invite = useChange((body: Schemas['InvitationCreate']) =>
    call(
      api.POST('/api/v1/organizations/{organization_id}/invitations', {
        params: { path: { organization_id: organization.id }, header: keyFor(body) },
        body,
      }),
    ),
  )
  return (
    <Dialog title="Invite somebody" onClose={onClose}>
      <EntityForm
        groups={[
          {
            fields: [
              { name: 'email', label: 'E-mail', kind: 'email', required: true, maxLength: 320 },
              {
                name: 'role',
                label: 'Role',
                kind: 'select',
                required: true,
                options: roleOptions(managed),
              },
              SEND,
            ],
          },
        ]}
        action="Create invitation"
        onCancel={onClose}
        onSubmit={async ({ email, role, send }) => {
          onIssued(
            await invite.mutateAsync({
              email,
              role: role as Role,
              send_email: send === 'true',
            }),
          )
        }}
      >
        <p className="muted">
          An invitation is valid for {duration(settings.invitation_ttl_hours * 3600)} and works for
          this e-mail address only.
        </p>
        <RoleGuide roles={managed} />
      </EntityForm>
    </Dialog>
  )
}

function LinkDialog({ issued, onClose }: { issued: Issued; onClose: () => void }) {
  const { format } = useAccess()
  const [copied, setCopied] = useState(false)
  // Behind the #, the code is never sent to a server or written into its log.
  const link = `${window.location.origin}/invitation#code=${issued.token}`
  return (
    <Dialog title={`Invitation for ${issued.email}`} onClose={onClose}>
      <Notice tone="warning">
        This link is shown only now. Pass it on to {issued.email}
        {issued.email_queued ? '; an e-mail with a link of its own is on its way as well.' : '.'}
      </Notice>
      <code className="secret">{link}</code>
      <p className="muted">Valid until {format.dateTime(issued.expires_at)}</p>
      <div className="dialog__actions">
        <Button
          onClick={() => void navigator.clipboard.writeText(link).then(() => setCopied(true))}
        >
          {copied ? 'Copied' : 'Copy link'}
        </Button>
        <Button look="primary" onClick={onClose}>
          Done
        </Button>
      </div>
    </Dialog>
  )
}
