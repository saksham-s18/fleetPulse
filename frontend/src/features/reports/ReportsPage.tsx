import { Plus } from 'lucide-react'
import { useState } from 'react'
import { useParams } from 'react-router'
import { api, call } from '@/api/client'
import { useIdempotencyKey } from '@/api/idempotency'
import { readAll } from '@/api/pages'
import { useChange, useCommand, useRead } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { NotFoundPage } from '@/app/Guard'
import { Button } from '@/components/Button'
import { ConfirmDialog, Dialog } from '@/components/Dialog'
import { SelectFilter } from '@/components/Filters'
import { EntityForm, type FieldGroup } from '@/components/Form'
import { Page, Tabs } from '@/components/Page'
import { Empty, Notice, QueryView } from '@/components/States'
import { Status, statusOptions } from '@/components/Status'
import { Pager, Table } from '@/components/Table'
import { humanize, MISSING } from '@/lib/format'
import { given, useFilters } from '@/lib/hooks'
import { useDownload } from './ExportButton'
import { reportLabel, reportNeeds, reportOptions } from './kinds'

type Schedule = Schemas['ReportScheduleRead']
const MEMBER_PAGES = 5

export function ReportsPage() {
  const { tab = '' } = useParams()
  const { can } = useAccess()
  const manage = can('report:manage')
  if (tab !== '' && tab !== 'files') return <NotFoundPage />
  return tab === 'files' || !manage ? (
    <Files tabs={<ReportTabs manage={manage} />} />
  ) : (
    <Schedules tabs={<ReportTabs manage={manage} />} />
  )
}

function ReportTabs({ manage }: { manage: boolean }) {
  return (
    <Tabs
      label="Reports"
      tabs={
        manage
          ? [
              { to: '/reports', label: 'Schedules', end: true },
              { to: '/reports/files', label: 'Files' },
            ]
          : [{ to: '/reports/files', label: 'Files' }]
      }
    />
  )
}

const REPORTS = (
  <>For a report of any other period, open the figures under Analytics and download them as CSV.</>
)

function Schedules({ tabs }: { tabs: React.ReactNode }) {
  const { format } = useAccess()
  const { page, setPage } = useFilters([])
  const [open, setOpen] = useState<
    { kind: 'create' } | { kind: 'edit' | 'delete'; schedule: Schedule } | null
  >(null)
  const close = () => setOpen(null)
  const schedules = useRead(
    ['reports', 'schedules', page],
    (signal) =>
      call(
        api.GET('/api/v1/analytics/report-schedules', {
          signal,
          params: { query: { page, page_size: 25 } },
        }),
      ),
    { keep: true },
  )
  const toggle = useCommand(
    ({ id, enabled }: Schedule) =>
      call(
        api.PATCH('/api/v1/analytics/report-schedules/{schedule_id}', {
          params: { path: { schedule_id: id } },
          body: { enabled: !enabled },
        }),
      ),
    ({ enabled, name }) => `${name} is ${enabled ? 'on' : 'off'}`,
  )
  const remove = useChange(
    (id: string) =>
      call(
        api.DELETE('/api/v1/analytics/report-schedules/{schedule_id}', {
          params: { path: { schedule_id: id } },
        }),
      ),
    'Schedule deleted',
  )
  const add = (
    <Button look="primary" onClick={() => setOpen({ kind: 'create' })}>
      <Plus size={18} aria-hidden />
      Schedule a report
    </Button>
  )
  return (
    <Page title="Reports" note={REPORTS} actions={add}>
      {tabs}
      <section className="panel" aria-label="Schedules">
        <QueryView query={schedules} lines={5}>
          {(data) =>
            data.items.length === 0 ? (
              <Empty title="No scheduled reports yet" action={add}>
                FleetPulse can produce a report every day, week or month and tell the people who
                need it.
              </Empty>
            ) : (
              <>
                <Table
                  caption="Scheduled reports"
                  rows={data.items}
                  rowKey={(schedule) => schedule.id}
                  columns={[
                    { header: 'Name', cell: (schedule) => schedule.name },
                    { header: 'Report', cell: (schedule) => reportLabel(schedule.report) },
                    {
                      header: 'When',
                      cell: (schedule) =>
                        `${OCCASION[schedule.frequency]} at ${String(schedule.hour).padStart(2, '0')}:00`,
                    },
                    {
                      header: 'Next',
                      cell: (schedule) =>
                        schedule.enabled ? format.dateTime(schedule.next_run_at) : 'Off',
                    },
                    {
                      header: 'Recipients',
                      numeric: true,
                      cell: (schedule) =>
                        `${format.number(schedule.recipient_ids.length)}${schedule.email ? ', also by e-mail' : ''}`,
                    },
                    {
                      header: '',
                      cell: (schedule) => (
                        <span className="actions">
                          <Button small disabled={toggle.busy} onClick={() => toggle.run(schedule)}>
                            {schedule.enabled ? 'Switch off' : 'Switch on'}
                            <span className="visually-hidden"> {schedule.name}</span>
                          </Button>
                          <Button small onClick={() => setOpen({ kind: 'edit', schedule })}>
                            Edit<span className="visually-hidden"> {schedule.name}</span>
                          </Button>
                          <Button small onClick={() => setOpen({ kind: 'delete', schedule })}>
                            Delete<span className="visually-hidden"> {schedule.name}</span>
                          </Button>
                        </span>
                      ),
                    },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['schedule', 'schedules']} />
              </>
            )
          }
        </QueryView>
      </section>
      {open?.kind === 'create' && <ScheduleDialog schedule={null} onClose={close} />}
      {open?.kind === 'edit' && <ScheduleDialog schedule={open.schedule} onClose={close} />}
      {open?.kind === 'delete' && (
        <ConfirmDialog
          title={`Delete ${open.schedule.name}?`}
          action="Delete schedule"
          danger
          onConfirm={() => remove.mutateAsync(open.schedule.id)}
          onClose={close}
        >
          The files it has produced are deleted with it. This cannot be undone. To only pause it,
          switch it off.
        </ConfirmDialog>
      )}
    </Page>
  )
}

type Name = 'name' | 'report' | 'frequency' | 'hour' | 'email' | 'enabled'

function ScheduleDialog({ schedule, onClose }: { schedule: Schedule | null; onClose: () => void }) {
  const { settings, can, organization } = useAccess()
  const [recipients, setRecipients] = useState<readonly string[]>(schedule?.recipient_ids ?? [])
  const keyFor = useIdempotencyKey()
  const preferences = useRead(['notifications', 'preferences'], (signal) =>
    call(api.GET('/api/v1/notifications/preferences', { signal })),
  )
  const members = useRead(
    ['members', 'active'],
    (signal) =>
      readAll(
        (page) =>
          call(
            api.GET('/api/v1/organizations/{organization_id}/members', {
              signal,
              params: {
                path: { organization_id: organization.id },
                query: { page, page_size: 100, status: 'active' },
              },
            }),
          ),
        MEMBER_PAGES,
      ),
    { enabled: can('member:read') },
  )
  const create = useChange(
    (body: Schemas['ReportScheduleCreate']) =>
      call(api.POST('/api/v1/analytics/report-schedules', { body, headers: keyFor(body) })),
    ({ name }) => `${name} scheduled`,
  )
  const save = useChange(
    (body: Schemas['ReportScheduleUpdate']) =>
      call(
        api.PATCH('/api/v1/analytics/report-schedules/{schedule_id}', {
          params: { path: { schedule_id: schedule?.id ?? '' } },
          body,
        }),
      ),
    'Schedule saved',
  )
  const groups: FieldGroup<Name>[] = [
    {
      fields: [
        { name: 'name', label: 'Name', required: true, maxLength: 120, wide: true },
        ...(schedule
          ? []
          : [
              {
                name: 'report',
                label: 'Report',
                kind: 'select',
                required: true,
                options: reportOptions.filter(({ value }) =>
                  can(...reportNeeds(value as Schemas['ReportKind'])),
                ),
              } as const,
            ]),
        {
          name: 'frequency',
          label: 'How often',
          kind: 'select',
          required: true,
          options: [
            { value: 'daily', label: 'Every day' },
            { value: 'weekly', label: 'Every week, on Monday' },
            { value: 'monthly', label: 'Every month, on the first' },
          ],
        },
        {
          name: 'hour',
          label: 'Hour of the day',
          kind: 'number',
          required: true,
          min: 0,
          max: 23,
          step: 1,
          hint: `In ${settings.timezone}`,
        },
        { name: 'enabled', label: 'Switched on', kind: 'check' },
        {
          name: 'email',
          label: 'Also tell the recipients by e-mail',
          kind: 'check',
          hint:
            preferences.data?.email_available === false
              ? 'This FleetPulse installation sends no e-mail at the moment'
              : 'Only those whose own preferences allow it. The mail contains no figures',
        },
      ],
    },
  ]
  return (
    <Dialog title={schedule ? `Edit ${schedule.name}` : 'Schedule a report'} onClose={onClose}>
      <EntityForm
        groups={groups}
        initial={
          schedule
            ? {
                name: schedule.name,
                frequency: schedule.frequency,
                hour: String(schedule.hour),
                enabled: schedule.enabled ? 'true' : '',
                email: schedule.email ? 'true' : '',
              }
            : { frequency: 'weekly', hour: '6', enabled: 'true' }
        }
        action={schedule ? 'Save changes' : 'Schedule report'}
        onCancel={onClose}
        onSubmit={async (values) => {
          const body = {
            name: values.name,
            frequency: values.frequency as Schemas['ReportFrequency'],
            hour: Number(values.hour),
            email: values.email === 'true',
            enabled: values.enabled === 'true',
            recipient_ids: [...recipients],
          }
          if (schedule) await save.mutateAsync(body)
          else await create.mutateAsync({ ...body, report: values.report as Schemas['ReportKind'] })
          onClose()
        }}
      >
        {can('member:read') && (
          <fieldset className="field">
            <legend className="field__label">Who is told when it is ready</legend>
            <QueryView query={members} lines={3}>
              {({ items, complete }) => (
                <>
                  <div className="picker">
                    {items.map((member) => (
                      <label key={member.user_id} className="check">
                        <input
                          type="checkbox"
                          checked={recipients.includes(member.user_id)}
                          onChange={(event) =>
                            setRecipients((current) =>
                              event.target.checked
                                ? [...current, member.user_id]
                                : current.filter((id) => id !== member.user_id),
                            )
                          }
                        />
                        <span>
                          {member.email} <span className="muted">{humanize(member.role)}</span>
                        </span>
                      </label>
                    ))}
                  </div>
                  {!complete && (
                    <p className="muted">There are more members than can be listed here.</p>
                  )}
                </>
              )}
            </QueryView>
            <p className="field__hint">Everybody else who may see figures finds it under Files.</p>
          </fieldset>
        )}
      </EntityForm>
    </Dialog>
  )
}

const OCCASION: Record<Schemas['ReportFrequency'], string> = {
  daily: 'Every day',
  weekly: 'Mondays',
  monthly: 'First of the month',
}

const FAILURES: Record<string, string> = {
  too_many_rows: 'There were too many rows for one file.',
  internal_error: 'Something went wrong while it was produced.',
  database_timeout: 'It took too long.',
}
const REFRESH_MS = 60_000

function Files({ tabs }: { tabs: React.ReactNode }) {
  const { can, format } = useAccess()
  const { values, page, active, update, setPage } = useFilters(['status'])
  const file = useDownload()
  const query = {
    page,
    page_size: 25,
    status: given<Schemas['ReportRunStatus']>(values.status),
  }
  const runs = useRead(
    ['reports', 'runs', query],
    (signal) => call(api.GET('/api/v1/analytics/report-runs', { signal, params: { query } })),
    { keep: true, refetchInterval: REFRESH_MS },
  )
  return (
    <Page title="Reports" note={REPORTS}>
      {tabs}
      <div className="filters">
        <SelectFilter
          label="Status"
          value={values.status}
          options={statusOptions('run')}
          onChange={(status) => update({ status })}
        />
      </div>
      <section className="panel" aria-label="Files">
        <QueryView query={runs} lines={5}>
          {(data) =>
            data.items.length === 0 ? (
              active ? (
                <Empty
                  title="No file with this status"
                  action={<Button onClick={() => update({ status: '' })}>Clear filter</Button>}
                />
              ) : (
                <Empty title="No files yet">
                  Scheduled reports appear here once their first day, week or month is over.
                </Empty>
              )
            ) : (
              <>
                {data.items.some((run) => run.status === 'failed') && (
                  <Notice tone="warning">
                    A failed report is not repeated. Download the same period under Analytics.
                  </Notice>
                )}
                <Table
                  caption="Produced reports, newest first"
                  rows={data.items}
                  rowKey={(run) => run.id}
                  columns={[
                    { header: 'Report', cell: (run) => reportLabel(run.report) },
                    {
                      header: 'Period',
                      cell: (run) =>
                        run.first_day === run.last_day
                          ? format.day(run.first_day)
                          : `${format.day(run.first_day)} to ${format.day(run.last_day)}`,
                    },
                    {
                      header: 'Status',
                      cell: (run) => (
                        <>
                          <Status of="run" value={run.status} />
                          {run.status === 'failed' && run.last_error && (
                            <div className="muted">
                              {FAILURES[run.last_error] ?? humanize(run.last_error)}
                            </div>
                          )}
                        </>
                      ),
                    },
                    {
                      header: 'Rows',
                      numeric: true,
                      cell: (run) => format.number(run.row_count),
                    },
                    {
                      header: 'Finished',
                      cell: (run) => (run.finished_at ? format.dateTime(run.finished_at) : MISSING),
                    },
                    {
                      header: '',
                      cell: (run) =>
                        run.status === 'succeeded' &&
                        can(...reportNeeds(run.report)) && (
                          <Button
                            small
                            disabled={file.busy}
                            onClick={() =>
                              void file.run(`/api/v1/analytics/report-runs/${run.id}/download`)
                            }
                          >
                            Download
                          </Button>
                        ),
                    },
                  ]}
                />
                <Pager page={data} onPage={setPage} noun={['file', 'files']} />
              </>
            )
          }
        </QueryView>
      </section>
    </Page>
  )
}
