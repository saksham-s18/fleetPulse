import { Plus } from 'lucide-react'
import { useId, useMemo, useState } from 'react'
import { useNavigate, useParams } from 'react-router'
import { api, call } from '@/api/client'
import { ApiError } from '@/api/errors'
import { useIdempotencyKey } from '@/api/idempotency'
import { useChange } from '@/api/queries'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { Choices } from '@/components/Choices'
import { EntityForm } from '@/components/Form'
import { Page } from '@/components/Page'
import { QueryView } from '@/components/States'
import { distance, eastOf } from '@/features/map/geometry'
import { MapView, type LatLng, type MapArea, type MapHandle } from '@/features/map/MapView'
import { PointList } from '@/features/map/PointList'
import { emptyPoint, newPoint, positionOf, positionsOf, type Point } from '@/features/map/points'
import { useAround } from '@/features/map/useAround'
import { usePointEditor } from '@/features/map/usePointEditor'
import { VehicleLink } from '@/features/shared/names'
import { VehiclePicker } from '@/features/shared/pickers'
import type { Geofence } from './areas'
import { useGeofence } from './GeofencePage'

const MAX_RADIUS_M = 500_000
const MIN_CORNERS = 3

type Shape = Schemas['GeofenceShape']
type Geometry = Pick<
  Schemas['GeofenceCreate'],
  'shape' | 'center_latitude' | 'center_longitude' | 'radius_meters' | 'vertices'
>

export function NewGeofencePage() {
  const navigate = useNavigate()
  const keyFor = useIdempotencyKey()
  const create = useChange(
    (body: Schemas['GeofenceCreate']) =>
      call(api.POST('/api/v1/geofences', { params: { header: keyFor(body) }, body })),
    ({ name }) => `${name} created`,
  )
  return (
    <Page
      title="New geofence"
      note="Press the map to place it, then drag its points."
      back={{ to: '/geofences', label: 'Geofences' }}
    >
      <Editor
        geofence={null}
        action="Create geofence"
        onCancel={() => void navigate('/geofences')}
        onSave={async (values) => {
          const { id } = await create.mutateAsync(values)
          void navigate(`/geofences/${id}`)
        }}
      />
    </Page>
  )
}

export function EditGeofencePage() {
  const { geofenceId = '' } = useParams()
  const navigate = useNavigate()
  const geofence = useGeofence(geofenceId)
  const show = `/geofences/${geofenceId}`
  const update = useChange(
    (body: Schemas['GeofenceUpdate']) =>
      call(
        api.PATCH('/api/v1/geofences/{geofence_id}', {
          params: { path: { geofence_id: geofenceId } },
          body,
        }),
      ),
    'Geofence saved',
  )
  // What was opened is what is edited, even if somebody else saves in the meantime.
  const [opened, setOpened] = useState<Geofence | null>(null)
  if (geofence.data && !opened) setOpened(geofence.data)
  return (
    <Page
      title={opened ? `Edit ${opened.name}` : 'Edit geofence'}
      note="Drag the points, or press the map."
      back={{ to: show, label: opened?.name ?? 'Geofence' }}
    >
      {opened ? (
        <Editor
          geofence={opened}
          action="Save geofence"
          onCancel={() => void navigate(show)}
          onSave={async (values, area) => {
            const { shape, center_latitude, center_longitude, radius_meters, vertices, ...rest } =
              values
            await update.mutateAsync({
              ...rest,
              // A new area forgets which vehicles are inside, so it is sent only if it is one.
              ...(area
                ? { shape, center_latitude, center_longitude, radius_meters, vertices }
                : {}),
              description: values.description ?? null,
              expected_updated_at: opened.updated_at,
            })
            void navigate(show)
          }}
        />
      ) : (
        <div className="panel">
          <QueryView query={geofence}>{() => null}</QueryView>
        </div>
      )}
    </Page>
  )
}

function geometryOf(shape: Shape, center: Point, radius: string, corners: Point[]): Geometry {
  if (shape === 'circle') {
    const position = positionOf(center)
    if (!position)
      throw new ApiError(422, 'incomplete', 'Press the map where the middle of the circle is.')
    return {
      shape,
      center_latitude: position[0],
      center_longitude: position[1],
      radius_meters: Number(radius),
    }
  }
  const positions = positionsOf(corners)
  if (!positions || positions.length < MIN_CORNERS)
    throw new ApiError(422, 'incomplete', `An outline needs at least ${MIN_CORNERS} corners.`)
  return {
    shape,
    vertices: positions.map(([latitude, longitude]) => ({ latitude, longitude })),
  }
}

/** A round figure near `metres`, as a person would choose it. */
function rounded(metres: number): number {
  const unit = 10 ** Math.max(0, Math.floor(Math.log10(metres)) - 1)
  return Math.min(MAX_RADIUS_M, Math.max(1, Math.round(metres / unit) * unit))
}

function Editor({
  geofence,
  action,
  onSave,
  onCancel,
}: {
  geofence: Geofence | null
  action: string
  /** `area` says whether the area is another one than before. */
  onSave: (values: Schemas['GeofenceCreate'], area: boolean) => Promise<unknown>
  onCancel: () => void
}) {
  const { can } = useAccess()
  const around = useAround()
  const [shape, setShape] = useState<Shape>(geofence?.shape ?? 'circle')
  const [center, setCenter] = useState<Point>(() =>
    geofence?.center_latitude != null && geofence.center_longitude != null
      ? newPoint([geofence.center_latitude, geofence.center_longitude])
      : emptyPoint(),
  )
  const [radius, setRadius] = useState(String(geofence?.radius_meters ?? ''))
  const [corners, setCorners] = useState<Point[]>(() =>
    (geofence?.vertices ?? []).map(({ latitude, longitude }) => newPoint([latitude, longitude])),
  )
  const [scope, setScope] = useState<'all' | 'one'>(geofence?.vehicle_id ? 'one' : 'all')
  const [vehicle, setVehicle] = useState(geofence?.vehicle_id ?? '')
  const outline = usePointEditor(corners, setCorners, { noun: 'Corner', closed: true })
  const [before] = useState(() => JSON.stringify([shape, center, radius, corners]))

  const { latitude, longitude } = center
  const middle = useMemo(() => positionOf({ latitude, longitude }), [latitude, longitude])
  const metres = Number(radius)
  const areas = useMemo<MapArea[]>(() => {
    if (shape === 'circle')
      return middle && metres > 0
        ? [
            {
              id: 'area',
              label: 'This geofence',
              shape: { kind: 'circle', center: middle, radius: metres },
              active: true,
            },
          ]
        : []
    return outline.path.length < 2
      ? []
      : [
          {
            id: 'area',
            label: 'This geofence',
            shape: { kind: 'polygon', points: outline.path },
            active: true,
          },
        ]
  }, [shape, middle, metres, outline.path])
  const circleHandles = useMemo<MapHandle[]>(
    () =>
      middle
        ? [
            { id: 'center', position: middle, label: 'Middle of the circle' },
            ...(metres > 0
              ? [{ id: 'edge', position: eastOf(middle, metres), label: 'Radius of the circle' }]
              : []),
          ]
        : [],
    [middle, metres],
  )

  function moveCircle(id: string, position: LatLng) {
    if (id === 'center') setCenter(newPoint(position))
    else if (middle)
      setRadius(String(Math.min(MAX_RADIUS_M, Math.max(1, Math.round(distance(middle, position))))))
  }
  function pick(position: LatLng, reach: number) {
    if (shape === 'polygon') {
      outline.add(position)
      return
    }
    setCenter(newPoint(position))
    if (!(metres > 0)) setRadius(String(rounded(reach)))
  }

  return (
    <div className="editor">
      <div className="editor__map">
        <MapView
          label="Map to draw on"
          areas={areas}
          handles={shape === 'circle' ? circleHandles : outline.handles}
          onMove={shape === 'circle' ? moveCircle : outline.move}
          onPick={pick}
          markers={around}
        />
        <p className="muted">
          {shape === 'circle'
            ? 'Press the map to move the circle. Drag the point on its edge to change the radius.'
            : 'Press the map to add a corner. Drag a small point between two corners to add one there.'}
        </p>
      </div>
      <section className="panel" aria-label="Geofence">
        <div className="panel__body">
          <EntityForm
            groups={[
              {
                fields: [
                  { name: 'name', label: 'Name', required: true, maxLength: 120, wide: true },
                  { name: 'description', label: 'Description', maxLength: 500, wide: true },
                ],
              },
              {
                legend: 'Notify people',
                fields: [
                  { name: 'enter', label: 'When a vehicle enters', kind: 'check', wide: true },
                  {
                    name: 'exit',
                    label: 'When a vehicle leaves',
                    kind: 'check',
                    wide: true,
                    hint: 'Every crossing is recorded as an alert in any case.',
                  },
                ],
              },
              {
                fields: [
                  {
                    name: 'dwell',
                    label: 'Seconds before a crossing counts',
                    kind: 'number',
                    required: true,
                    min: 0,
                    max: 86_400,
                    step: 1,
                    wide: true,
                    hint: 'More than 0 ignores vehicles that only pass the edge.',
                  },
                ],
              },
            ]}
            initial={{
              name: geofence?.name ?? '',
              description: geofence?.description ?? '',
              enter: geofence?.notify_on_enter ? 'true' : '',
              exit: geofence?.notify_on_exit ? 'true' : '',
              dwell: String(geofence?.dwell_seconds ?? 0),
            }}
            action={action}
            onCancel={onCancel}
            onSubmit={async (values) => {
              const geometry = geometryOf(shape, center, radius, corners)
              const now = JSON.stringify([shape, center, radius, corners])
              await onSave(
                {
                  name: values.name,
                  ...(values.description ? { description: values.description } : {}),
                  ...geometry,
                  vehicle_id: scope === 'one' ? vehicle : null,
                  dwell_seconds: Number(values.dwell),
                  notify_on_enter: values.enter === 'true',
                  notify_on_exit: values.exit === 'true',
                },
                now !== before,
              )
            }}
          >
            <Choices
              legend="Applies to"
              value={scope}
              options={[
                { value: 'all', label: 'Every vehicle' },
                { value: 'one', label: 'One vehicle' },
              ]}
              onChange={setScope}
            />
            {scope === 'one' && (
              <>
                {geofence?.vehicle_id && vehicle === geofence.vehicle_id && (
                  <p>
                    Now: <VehicleLink id={geofence.vehicle_id} />
                  </p>
                )}
                {can('vehicle:read') && <VehiclePicker value={vehicle} onChange={setVehicle} />}
              </>
            )}
            <Choices
              legend="Area"
              value={shape}
              options={[
                { value: 'circle', label: 'Circle' },
                { value: 'polygon', label: 'Outline' },
              ]}
              onChange={setShape}
            />
            {shape === 'circle' ? (
              <CircleFields
                center={center}
                radius={radius}
                onCenter={setCenter}
                onRadius={setRadius}
              />
            ) : (
              <>
                <PointList
                  label="Corners"
                  noun="Corner"
                  points={corners}
                  minimum={0}
                  onChange={setCorners}
                />
                <div>
                  <Button small onClick={() => setCorners([...corners, emptyPoint()])}>
                    <Plus size={16} aria-hidden />
                    Add corner
                  </Button>
                </div>
              </>
            )}
          </EntityForm>
        </div>
      </section>
    </div>
  )
}

function CircleFields({
  center,
  radius,
  onCenter,
  onRadius,
}: {
  center: Point
  radius: string
  onCenter: (center: Point) => void
  onRadius: (radius: string) => void
}) {
  const id = useId()
  const fields = [
    {
      label: 'Latitude of the middle',
      value: center.latitude,
      min: -90,
      max: 90,
      set: (latitude: string) => onCenter({ ...center, latitude }),
    },
    {
      label: 'Longitude of the middle',
      value: center.longitude,
      min: -180,
      max: 180,
      set: (longitude: string) => onCenter({ ...center, longitude }),
    },
    { label: 'Radius in metres', value: radius, min: 1, max: MAX_RADIUS_M, set: onRadius },
  ]
  return (
    <div className="form__grid">
      {fields.map(({ label, value, min, max, set }, index) => (
        <div key={label} className="field">
          <label className="field__label" htmlFor={`${id}-${index}`}>
            {label}
          </label>
          <input
            id={`${id}-${index}`}
            className="input"
            type="number"
            step="any"
            required
            min={min}
            max={max}
            value={value}
            onChange={(event) => set(event.target.value)}
          />
        </div>
      ))}
    </div>
  )
}
