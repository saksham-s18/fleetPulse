import { Plus } from 'lucide-react'
import { useMemo, useState } from 'react'
import { useNavigate, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { ApiError } from '@/api/errors'
import { useIdempotencyKey } from '@/api/idempotency'
import { useChange } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { EntityForm, type FieldGroup } from '@/components/Form'
import { Page } from '@/components/Page'
import { Notice, QueryView } from '@/components/States'
import { length } from '@/features/map/geometry'
import { MapView, type MapLine } from '@/features/map/MapView'
import { PointList } from '@/features/map/PointList'
import { emptyPoint, newPoint, positionsOf, type Point } from '@/features/map/points'
import { useAround } from '@/features/map/useAround'
import { usePointEditor } from '@/features/map/usePointEditor'
import { stopsOf, useRoute, type Revision, type Route } from './path'

const MIN_STOPS = 2
const MAX_STOPS = 100

type Stops = Schemas['RouteStop'][]
type Names = 'name' | 'description'

const ABOUT: readonly FieldGroup<Names>[] = [
  {
    fields: [
      { name: 'name', label: 'Name', required: true, maxLength: 120, wide: true },
      { name: 'description', label: 'Description', maxLength: 500, wide: true },
    ],
  },
]

export function NewRoutePage() {
  const navigate = useNavigate()
  const keyFor = useIdempotencyKey()
  const create = useChange(
    (body: Schemas['RouteCreate']) =>
      call(api.POST('/api/v1/routes', { params: { header: keyFor(body) }, body })),
    ({ name }) => `${name} created`,
  )
  return (
    <Page
      title="Plan a route"
      note="Press the map at every stop, in the order they are visited."
      back={{ to: '/routes', label: 'Routes' }}
    >
      <Editor
        revision={null}
        about={ABOUT}
        action="Create route"
        onCancel={() => void navigate('/routes')}
        onSave={async (stops, { name, description }) => {
          const { id } = await create.mutateAsync({
            name,
            ...(description ? { description } : {}),
            stops,
          })
          void navigate(`/routes/${id}`)
        }}
      />
    </Page>
  )
}

export function EditRoutePage() {
  const { routeId = '' } = useParams()
  const navigate = useNavigate()
  const route = useRoute(routeId)
  const show = `/routes/${routeId}`
  const revise = useChange(
    (body: Schemas['RouteRevise']) =>
      call(
        api.POST('/api/v1/routes/{route_id}/revisions', {
          params: { path: { route_id: routeId } },
          body,
        }),
      ),
    'Route saved as a new version',
  )
  // What was opened is what is edited, even if somebody else saves in the meantime.
  const [opened, setOpened] = useState<Route | null>(null)
  if (route.data && !opened) setOpened(route.data)
  const revision = opened?.current
  return (
    <Page
      title={opened ? `Stops of ${opened.name}` : 'Stops of the route'}
      note="Shipments that already use the route keep the version they were given."
      back={{ to: show, label: opened?.name ?? 'Route' }}
    >
      {revision ? (
        <Editor
          revision={revision}
          about={[]}
          action={`Save as version ${revision.revision + 1}`}
          onCancel={() => void navigate(show)}
          onSave={async (stops) => {
            await revise.mutateAsync({ stops, based_on_revision: revision.revision })
            void navigate(show)
          }}
        />
      ) : (
        <div className="panel">
          <QueryView query={route}>{() => null}</QueryView>
        </div>
      )}
    </Page>
  )
}

function Editor({
  revision,
  about,
  action,
  onSave,
  onCancel,
}: {
  revision: Revision | null
  about: readonly FieldGroup<Names>[]
  action: string
  onSave: (stops: Stops, about: Record<Names, string>) => Promise<unknown>
  onCancel: () => void
}) {
  const { format } = useAccess()
  const around = useAround()
  const [points, setPoints] = useState<Point[]>(() =>
    revision
      ? stopsOf(revision).map(({ name, position }) => newPoint(position, name))
      : [emptyPoint(), emptyPoint()],
  )
  const { path, handles, move, add } = usePointEditor(points, setPoints, {
    noun: 'Stop',
    closed: false,
  })
  const lines = useMemo<MapLine[]>(
    () => (path.length > 1 ? [{ kind: 'plan', points: path }] : []),
    [path],
  )
  return (
    <div className="editor">
      <div className="editor__map">
        <MapView
          label="Map to plan on"
          lines={lines}
          handles={handles}
          onMove={move}
          onPick={add}
          markers={around}
        />
        <p className="muted">
          Drag a stop to move it, or a small point between two stops to add one there. The lines are
          straight: roads are longer.
        </p>
      </div>
      <section className="panel" aria-label="Route">
        <div className="panel__body">
          {revision?.geometry && (
            <Notice tone="warning">
              This version has a detailed path that was imported through the API. Saving the stops
              here replaces it with straight lines.
            </Notice>
          )}
          <EntityForm
            groups={about}
            action={action}
            onCancel={onCancel}
            onSubmit={async (values) => {
              const positions = positionsOf(points)
              if (!positions || positions.length < MIN_STOPS)
                throw new ApiError(422, 'incomplete', 'A route needs at least two stops.')
              await onSave(
                positions.map(([latitude, longitude], index) => {
                  const name = points[index]?.name.trim()
                  return { ...(name ? { name } : {}), latitude, longitude }
                }),
                values,
              )
            }}
          >
            <PointList
              label="Stops"
              noun="Stop"
              named
              points={points}
              minimum={MIN_STOPS}
              onChange={setPoints}
            />
            <div>
              <Button
                small
                disabled={points.length >= MAX_STOPS}
                onClick={() => setPoints([...points, emptyPoint()])}
              >
                <Plus size={16} aria-hidden />
                Add stop
              </Button>
            </div>
            {path.length > 1 && (
              <p>
                Straight-line distance: <strong>{format.distanceKm(length(path) / 1000)}</strong>
              </p>
            )}
          </EntityForm>
        </div>
      </section>
    </div>
  )
}
