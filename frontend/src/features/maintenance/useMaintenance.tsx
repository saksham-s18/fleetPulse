import { useRef, useState, type ReactNode } from 'react'
import { api, call } from '@/api/client'
import { useIdempotencyKey } from '@/api/idempotency'
import { useChange, useCommand } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { changedValues, EntityForm, optionsFrom, type FieldGroup } from '@/components/Form'
import { VehiclePicker } from '@/features/shared/pickers'
import { fromZonedInput, toZonedInput } from '@/lib/time'

export type Work = Schemas['MaintenanceRead']
/** The vehicle that is worked on. */
export type Subject = Pick<Schemas['PairedVehicle'], 'id' | 'registration_number'>

export const KINDS: Record<Schemas['MaintenanceKind'], string> = {
  inspection: 'Inspection',
  service: 'Service',
  repair: 'Repair',
  other: 'Other',
}

type Open =
  | { kind: 'schedule'; vehicle: Subject | null; like?: Work }
  | { kind: 'cancel' | 'complete' | 'edit'; work: Work; vehicle: Subject }

/**
 * What can be done with maintenance. The dialogs belong to the page, not to a row:
 * completed work leaves the list while its follow-up is still being scheduled.
 */
export function useMaintenance() {
  const { can } = useAccess()
  const [open, setOpen] = useState<Open | null>(null)
  const close = () => setOpen(null)
  const start = useCommand(
    (work: Work) =>
      call(
        api.POST('/api/v1/maintenance/{maintenance_id}/start', {
          params: { path: { maintenance_id: work.id } },
        }),
      ),
    'Maintenance started. The vehicle cannot be assigned until it is done.',
  )
  const write = can('vehicle:write')

  function actions(work: Work, vehicle: Subject): ReactNode {
    const running = work.status === 'in_progress'
    if (!write || (work.status !== 'scheduled' && !running)) return null
    const about = <span className="visually-hidden"> {work.title}</span>
    return (
      <span className="actions">
        {running ? (
          <Button small onClick={() => setOpen({ kind: 'complete', work, vehicle })}>
            Complete{about}
          </Button>
        ) : (
          <Button small disabled={start.busy} onClick={() => start.run(work)}>
            Start{about}
          </Button>
        )}
        <Button small onClick={() => setOpen({ kind: 'edit', work, vehicle })}>
          Edit{about}
        </Button>
        <Button small onClick={() => setOpen({ kind: 'cancel', work, vehicle })}>
          Cancel{about}
        </Button>
      </span>
    )
  }

  return {
    /** Whether anything can be changed at all. */
    write,
    actions,
    schedule: (vehicle: Subject | null) => setOpen({ kind: 'schedule', vehicle }),
    dialogs: open && (
      <>
        {open.kind === 'schedule' && (
          <ScheduleDialog vehicle={open.vehicle} like={open.like} onClose={close} />
        )}
        {open.kind === 'edit' && <EditDialog work={open.work} onClose={close} />}
        {open.kind === 'cancel' && <CancelDialog work={open.work} onClose={close} />}
        {open.kind === 'complete' && (
          <CompleteDialog
            work={open.work}
            onClose={close}
            onNext={() => setOpen({ kind: 'schedule', vehicle: open.vehicle, like: open.work })}
          />
        )}
      </>
    ),
  }
}

type Name = 'title' | 'kind' | 'scheduled_for' | 'notes'

function fields(timezone: string, dated = true): FieldGroup<Name>[] {
  return [
    {
      fields: [
        { name: 'title', label: 'What is to be done', required: true, maxLength: 200, wide: true },
        {
          name: 'kind',
          label: 'Kind',
          kind: 'select',
          required: true,
          options: optionsFrom(KINDS),
        },
        ...(dated
          ? [
              {
                name: 'scheduled_for' as const,
                label: 'When',
                kind: 'datetime' as const,
                hint: `Time in ${timezone}. With a date, managers are reminded.`,
              },
            ]
          : []),
        { name: 'notes', label: 'Notes', kind: 'textarea', maxLength: 1000 },
      ],
    },
  ]
}

function ScheduleDialog({
  vehicle,
  like,
  onClose,
}: {
  vehicle: Subject | null
  /** Work that this repeats. */
  like?: Work | undefined
  onClose: () => void
}) {
  const { settings } = useAccess()
  const [chosen, setChosen] = useState(vehicle?.id ?? '')
  const keyFor = useIdempotencyKey()
  const schedule = useChange(
    (body: Schemas['MaintenanceCreate']) =>
      call(
        api.POST('/api/v1/vehicles/{vehicle_id}/maintenance', {
          params: { path: { vehicle_id: chosen }, header: keyFor([chosen, body]) },
          body,
        }),
      ),
    'Maintenance scheduled',
  )
  return (
    <Dialog
      title={vehicle ? `Maintenance for ${vehicle.registration_number}` : 'Schedule maintenance'}
      onClose={onClose}
    >
      <EntityForm
        groups={fields(settings.timezone)}
        initial={like ? { title: like.title, kind: like.kind } : {}}
        action="Schedule maintenance"
        onCancel={onClose}
        onSubmit={async ({ title, kind, scheduled_for, notes }) => {
          await schedule.mutateAsync({
            title,
            kind: kind as Schemas['MaintenanceKind'],
            ...(notes ? { notes } : {}),
            ...(scheduled_for
              ? { scheduled_for: fromZonedInput(scheduled_for, settings.timezone) }
              : {}),
          })
          onClose()
        }}
      >
        {!vehicle && <VehiclePicker value={chosen} onChange={setChosen} inWorkshop />}
      </EntityForm>
    </Dialog>
  )
}

function EditDialog({ work, onClose }: { work: Work; onClose: () => void }) {
  const { settings } = useAccess()
  // What was opened is what is edited, even if the list is read again meanwhile.
  const [opened] = useState(work)
  const save = useChange(
    (body: Schemas['MaintenanceUpdate']) =>
      call(
        api.PATCH('/api/v1/maintenance/{maintenance_id}', {
          params: { path: { maintenance_id: opened.id } },
          body,
        }),
      ),
    'Maintenance saved',
  )
  const initial = {
    title: opened.title,
    kind: opened.kind,
    scheduled_for: opened.scheduled_for
      ? toZonedInput(opened.scheduled_for, settings.timezone)
      : '',
    notes: opened.notes ?? '',
  }
  return (
    <Dialog title={`Edit “${opened.title}”`} onClose={onClose}>
      <EntityForm
        // Work that has begun has no date to move any more.
        groups={fields(settings.timezone, opened.status === 'scheduled')}
        initial={initial}
        action="Save"
        onCancel={onClose}
        onSubmit={async (values) => {
          const { title, kind, scheduled_for, notes } = changedValues(initial, values)
          await save.mutateAsync({
            ...(title ? { title } : {}),
            ...(kind ? { kind: kind as Schemas['MaintenanceKind'] } : {}),
            ...(notes === undefined ? {} : { notes: notes || null }),
            ...(scheduled_for === undefined
              ? {}
              : {
                  scheduled_for: scheduled_for
                    ? fromZonedInput(scheduled_for, settings.timezone)
                    : null,
                }),
            expected_updated_at: opened.updated_at,
          })
          onClose()
        }}
      />
    </Dialog>
  )
}

const NOTES = { label: 'Notes', required: false, maxLength: 1000 }

function CancelDialog({ work, onClose }: { work: Work; onClose: () => void }) {
  const cancel = useChange(
    (notes: string) =>
      call(
        api.POST('/api/v1/maintenance/{maintenance_id}/cancel', {
          params: { path: { maintenance_id: work.id } },
          body: notes ? { notes } : {},
        }),
      ),
    'Maintenance cancelled',
  )
  return (
    <ConfirmDialog
      title={`Cancel “${work.title}”?`}
      action="Cancel maintenance"
      danger
      reason={NOTES}
      onConfirm={(notes) => cancel.mutateAsync(notes)}
      onClose={onClose}
    >
      The record is kept as cancelled.{' '}
      {work.status === 'in_progress' && 'The vehicle becomes available again. '}
      Notes you enter replace the existing ones.
    </ConfirmDialog>
  )
}

function CompleteDialog({
  work,
  onClose,
  onNext,
}: {
  work: Work
  onClose: () => void
  onNext: () => void
}) {
  const [again, setAgain] = useState(false)
  const complete = useChange(
    (notes: string) =>
      call(
        api.POST('/api/v1/maintenance/{maintenance_id}/complete', {
          params: { path: { maintenance_id: work.id } },
          body: notes ? { notes } : {},
        }),
      ),
    'Maintenance completed',
  )
  const done = useRef(false)
  return (
    <ConfirmDialog
      title={`Complete “${work.title}”?`}
      action="Complete maintenance"
      reason={NOTES}
      onConfirm={async (notes) => {
        await complete.mutateAsync(notes)
        done.current = true
      }}
      onClose={() => (again && done.current ? onNext() : onClose())}
    >
      <p>The vehicle becomes available again. Notes you enter replace the existing ones.</p>
      <label className="check">
        <input
          type="checkbox"
          checked={again}
          onChange={(event) => setAgain(event.target.checked)}
        />
        <span>Schedule the next one afterwards</span>
      </label>
    </ConfirmDialog>
  )
}
