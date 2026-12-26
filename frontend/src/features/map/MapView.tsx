import 'leaflet/dist/leaflet.css'
import L from 'leaflet'
import { useEffect, useRef } from 'react'
import Supercluster from 'supercluster'
import outlineUrl from 'world-atlas/countries-50m.json?url'
import type { Freshness } from '@/components/Status'
import { config } from '@/config'

export type LatLng = [latitude: number, longitude: number]

export interface MapMarker {
  id: string
  position: LatLng
  label: string
  /** Read out and shown on hover, e.g. "Stale, 12 min ago". */
  note: string
  freshness: Freshness
  /** Degrees clockwise from north, for a vehicle that is moving. */
  heading: number | null
}

export interface MapLine {
  points: LatLng[]
  kind: 'plan' | 'track'
}

export interface MapPlace {
  position: LatLng
  label: string
}

/** A geofence: a circle or a closed outline. */
export type AreaShape =
  { kind: 'circle'; center: LatLng; radius: number } | { kind: 'polygon'; points: LatLng[] }

export interface MapArea {
  id: string
  label: string
  shape: AreaShape
  /** Paused areas are drawn with a broken line. */
  active: boolean
}

/** A point that can be moved with the mouse, a finger or the arrow keys. */
export interface MapHandle {
  id: string
  position: LatLng
  label: string
  /** Shown on the point, e.g. the number of a stop. */
  text?: string
  /** Between two points: moving it makes a new one. */
  ghost?: boolean
}

interface Props {
  label: string
  areas?: readonly MapArea[]
  handles?: readonly MapHandle[]
  /** `done` is false while a point is still being dragged. */
  onMove?: (id: string, position: LatLng, done: boolean) => void
  /** Somebody pressed the map; `reach` is what a finger's width covers there, in metres. */
  onPick?: (position: LatLng, reach: number) => void
  onArea?: (id: string) => void
  markers?: readonly MapMarker[]
  lines?: readonly MapLine[]
  places?: readonly MapPlace[]
  selected?: string | null
  onSelect?: (id: string) => void
  inline?: boolean
}

const NONE: never[] = []
const FOCUS_ZOOM = 14

/** The shape says how current a position is; the colour only repeats it. */
function symbol({ freshness, heading }: MapMarker): HTMLElement {
  const draw = (name: string, attributes: Record<string, string>) => {
    const element = document.createElementNS('http://www.w3.org/2000/svg', name)
    for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value)
    return element
  }
  const svg = draw('svg', { viewBox: '-14 -14 28 28', width: '28', height: '28' })
  if (freshness === 'live') {
    if (heading !== null)
      svg.append(
        draw('path', {
          d: 'M0,-13 L6,-4 L-6,-4 Z',
          fill: 'var(--rail)',
          transform: `rotate(${heading})`,
        }),
      )
    svg.append(draw('circle', { r: '7', fill: 'var(--good)', stroke: '#fff', 'stroke-width': '2' }))
  } else if (freshness === 'stale') {
    svg.append(
      draw('circle', { r: '7', fill: '#fff', stroke: 'var(--warning)', 'stroke-width': '4' }),
    )
  } else {
    svg.append(
      draw('circle', { r: '8', fill: '#fff', stroke: 'var(--critical)', 'stroke-width': '2' }),
      draw('path', {
        d: 'M-3.5,-3.5 L3.5,3.5 M3.5,-3.5 L-3.5,3.5',
        stroke: 'var(--critical)',
        'stroke-width': '2.5',
      }),
    )
  }
  const holder = document.createElement('div')
  holder.append(svg)
  return holder
}

/** Text from the API goes into the page as text, never as markup. */
function textElement(...lines: string[]): HTMLElement {
  const box = document.createElement('div')
  lines.forEach((line, index) => {
    const row = document.createElement(index === 0 ? 'strong' : 'div')
    row.textContent = line
    box.append(row)
  })
  return box
}

function drawOutline(map: L.Map, isGone: () => boolean) {
  // Country borders, served with the application: no third party learns what is viewed.
  void Promise.all([fetch(outlineUrl).then((answer) => answer.json()), import('topojson-client')])
    .then(([world, topojson]) => {
      if (isGone()) return
      const topology = world as Parameters<typeof topojson.feature>[0]
      const countries = topology.objects.countries
      if (!countries) return
      L.geoJSON(topojson.feature(topology, countries), {
        interactive: false,
        style: {
          color: 'var(--line-strong)',
          weight: 1,
          fillColor: 'var(--surface)',
          fillOpacity: 1,
        },
      })
        .addTo(map)
        .bringToBack()
    })
    .catch(() => undefined)
}

/** Leaflet neither names such markers nor lets the keyboard press them. */
function describe(marker: L.Marker, id: string, text: string, press: (() => void) | null) {
  const element = marker.getElement()
  if (!element) return
  element.dataset.marker = id
  element.setAttribute('aria-label', text)
  if (press === null) {
    element.setAttribute('role', 'img')
    return
  }
  marker.on('click', press)
  element.addEventListener('keydown', (event) => {
    if (event.key !== 'Enter' && event.key !== ' ') return
    event.preventDefault()
    press()
  })
}

const KEY_STEP_PX = 10
const REACH_PX = 60
const ARROWS: Record<string, [x: number, y: number]> = {
  ArrowUp: [0, -1],
  ArrowDown: [0, 1],
  ArrowLeft: [-1, 0],
  ArrowRight: [1, 0],
}

function toLatLng({ lat, lng }: L.LatLng): LatLng {
  // A map can be dragged around the world more than once.
  const { lng: longitude } = L.latLng(lat, lng).wrap()
  return [Number(lat.toFixed(6)), Number(longitude.toFixed(6))]
}

function boundsOf(shape: AreaShape): LatLng[] {
  if (shape.kind === 'polygon') return shape.points
  const box = L.latLng(shape.center).toBounds(shape.radius * 2)
  return [
    [box.getSouth(), box.getWest()],
    [box.getNorth(), box.getEast()],
  ]
}

export function MapView({
  label,
  areas = NONE,
  handles = NONE,
  onMove,
  onPick,
  onArea,
  markers = NONE,
  lines = NONE,
  places = NONE,
  selected = null,
  onSelect,
  inline = false,
}: Props) {
  const box = useRef<HTMLDivElement>(null)
  const view = useRef<{
    map: L.Map
    markers: L.LayerGroup
    lines: L.LayerGroup
    areas: L.LayerGroup
    handles: L.LayerGroup
  } | null>(null)
  const points = useRef(new Map<string, { marker: L.Marker; look: string }>())
  const dragging = useRef<string | null>(null)
  // The newest handlers, without drawing everything again when they change.
  const act = useRef({ onMove, onPick, onArea })
  useEffect(() => {
    act.current = { onMove, onPick, onArea }
  }, [onMove, onPick, onArea])
  const fitted = useRef(false)
  const redraw = useRef<() => void>(() => undefined)

  useEffect(() => {
    if (!box.current) return
    let gone = false
    const map = L.map(box.current, { zoomControl: true, worldCopyJump: true, maxZoom: 19 })
    map.setView([48, 10], 4)
    const { mapTiles } = config()
    if (mapTiles) {
      L.tileLayer(mapTiles.url, { attribution: mapTiles.attribution, maxZoom: 19 }).addTo(map)
    } else {
      map.attributionControl.setPrefix(false)
      map.attributionControl.addAttribution('Borders: Natural Earth')
      drawOutline(map, () => gone)
    }
    view.current = {
      map,
      areas: L.layerGroup().addTo(map),
      lines: L.layerGroup().addTo(map),
      markers: L.layerGroup().addTo(map),
      handles: L.layerGroup().addTo(map),
    }
    const known = points.current
    map.on('click', ({ latlng, containerPoint }) => {
      if (!act.current.onPick) return
      fitted.current = true // Somebody is drawing here, so the view stays where it is.
      const beside = map.containerPointToLatLng(containerPoint.add([REACH_PX, 0]))
      act.current.onPick(toLatLng(latlng), map.distance(latlng, beside))
    })
    map.on('moveend zoomend', () => redraw.current())
    // From the first touch on, the view is the user's.
    const taken = () => (fitted.current = true)
    for (const event of ['pointerdown', 'wheel', 'keydown'])
      box.current.addEventListener(event, taken, { passive: true })
    const observer =
      typeof ResizeObserver === 'undefined'
        ? null
        : new ResizeObserver(() => map.invalidateSize({ animate: false }))
    observer?.observe(box.current)
    return () => {
      gone = true
      observer?.disconnect()
      map.remove()
      view.current = null
      known.clear()
      fitted.current = false
    }
  }, [])

  useEffect(() => {
    const current = view.current
    if (!current) return
    const { map } = current
    const byId = new Map(markers.map((marker) => [marker.id, marker]))
    const index = new Supercluster<{ id: string }>({ radius: 48, maxZoom: 13 }).load(
      markers
        // The selected vehicle is always visible, never inside a cluster.
        .filter((marker) => marker.id !== selected)
        .map((marker) => ({
          type: 'Feature',
          geometry: { type: 'Point', coordinates: [marker.position[1], marker.position[0]] },
          properties: { id: marker.id },
        })),
    )

    const place = (marker: MapMarker) => {
      const icon = L.divIcon({
        className: marker.id === selected ? 'marker marker--selected' : 'marker',
        html: symbol(marker),
        iconSize: [28, 28],
      })
      const drawn = L.marker(marker.position, {
        icon,
        zIndexOffset: marker.id === selected ? 1000 : 0,
        keyboard: onSelect !== undefined,
        // Where it cannot be selected, a press on it is a press on the map.
        bubblingMouseEvents: onSelect === undefined,
      })
        .bindTooltip(textElement(marker.label, marker.note), { direction: 'top', offset: [0, -12] })
        .addTo(current.markers)
      describe(
        drawn,
        marker.id,
        `${marker.label}, ${marker.note}`,
        onSelect ? () => onSelect(marker.id) : null,
      )
    }

    redraw.current = () => {
      // New positions replace the markers; whoever is on one with the keyboard stays there.
      const focused = box.current?.contains(document.activeElement)
        ? (document.activeElement as HTMLElement).dataset.marker
        : undefined
      current.markers.clearLayers()
      const bounds = map.getBounds().pad(0.2)
      const visible = index.getClusters(
        [bounds.getWest(), bounds.getSouth(), bounds.getEast(), bounds.getNorth()],
        Math.round(map.getZoom()),
      )
      for (const feature of visible) {
        const [longitude = 0, latitude = 0] = feature.geometry.coordinates
        if ('cluster' in feature.properties) {
          const { point_count: count, cluster_id: id } = feature.properties
          const size = 32 + Math.min(20, Math.log2(count) * 3)
          const badge = document.createElement('div')
          badge.className = 'cluster'
          badge.textContent = count.toLocaleString('en-GB')
          const cluster = L.marker([latitude, longitude], {
            icon: L.divIcon({ className: '', html: badge, iconSize: [size, size] }),
          }).addTo(current.markers)
          describe(cluster, `cluster-${id}`, `${count} vehicles; zoom in`, () => {
            map.setView([latitude, longitude], index.getClusterExpansionZoom(id))
          })
        } else {
          const marker = byId.get(feature.properties.id)
          if (marker) place(marker)
        }
      }
      const chosen = selected === null ? undefined : byId.get(selected)
      if (chosen) place(chosen)
      if (focused !== undefined)
        box.current
          ?.querySelector<HTMLElement>(`[data-marker="${CSS.escape(focused)}"]`)
          ?.focus({ preventScroll: true })
    }
    redraw.current()
  }, [markers, selected, onSelect])

  useEffect(() => {
    const current = view.current
    if (!current) return
    current.lines.clearLayers()
    for (const line of lines) {
      L.polyline(line.points, {
        color: line.kind === 'plan' ? 'var(--line-strong)' : 'var(--accent)',
        weight: line.kind === 'plan' ? 5 : 3,
        interactive: false,
      }).addTo(current.lines)
    }
    for (const { position, label: name } of places) {
      L.circleMarker(position, {
        radius: 6,
        color: 'var(--ink)',
        weight: 3,
        fillColor: '#fff',
        fillOpacity: 1,
        interactive: false,
      })
        .bindTooltip(textElement(name), {
          permanent: true,
          direction: 'right',
          offset: [8, 0],
          className: 'marker-label',
        })
        .addTo(current.lines)
    }
  }, [lines, places])

  useEffect(() => {
    const current = view.current
    if (!current) return
    current.areas.clearLayers()
    for (const { id, label: name, shape, active } of areas) {
      const look: L.PathOptions = {
        color: active ? 'var(--accent)' : 'var(--neutral)',
        weight: 2,
        fillOpacity: 0.12,
        interactive: onArea !== undefined,
        ...(active ? {} : { dashArray: '6 6' }),
      }
      const drawn =
        shape.kind === 'circle'
          ? L.circle(shape.center, { ...look, radius: shape.radius })
          : L.polygon(shape.points, look)
      drawn.bindTooltip(textElement(name), { sticky: true }).addTo(current.areas)
      if (onArea !== undefined) drawn.on('click', () => act.current.onArea?.(id))
    }
  }, [areas, onArea])

  useEffect(() => {
    const current = view.current
    if (!current) return
    const { map } = current
    const known = points.current
    const wanted = new Set(handles.map((handle) => handle.id))
    for (const [id, { marker }] of known) {
      if (wanted.has(id)) continue
      marker.remove()
      known.delete(id)
    }
    for (const { id, position, label: name, text = '', ghost = false } of handles) {
      const look = JSON.stringify([name, text, ghost])
      const existing = known.get(id)
      if (existing?.look === look) {
        if (dragging.current !== id) existing.marker.setLatLng(position)
        continue
      }
      const focused = existing?.marker.getElement() === document.activeElement
      existing?.marker.remove()
      const face = document.createElement('span')
      face.textContent = text
      const marker = L.marker(position, {
        draggable: true,
        autoPan: true,
        keyboard: true,
        zIndexOffset: ghost ? 0 : 500,
        icon: L.divIcon({
          className: ghost ? 'handle handle--ghost' : 'handle',
          html: face,
          iconSize: ghost ? [16, 16] : [26, 26],
        }),
      })
      marker.addTo(current.handles)
      const element = marker.getElement()
      if (element) {
        element.dataset.handle = id
        element.setAttribute('aria-label', name)
        element.addEventListener('keydown', (event) => {
          const step = ARROWS[event.key]
          if (!step) return
          event.preventDefault()
          event.stopPropagation() // The arrow keys would move the map as well.
          const from = map.latLngToContainerPoint(marker.getLatLng())
          const to = from.add([step[0] * KEY_STEP_PX, step[1] * KEY_STEP_PX])
          act.current.onMove?.(id, toLatLng(map.containerPointToLatLng(to)), true)
        })
        if (focused) element.focus({ preventScroll: true })
      }
      marker.on('dragstart', () => {
        dragging.current = id
      })
      marker.on('drag', () => act.current.onMove?.(id, toLatLng(marker.getLatLng()), false))
      marker.on('dragend', () => {
        dragging.current = null
        act.current.onMove?.(id, toLatLng(marker.getLatLng()), true)
      })
      known.set(id, { marker, look })
    }
  }, [handles])

  // Everything in view once, when there is something; afterwards the map is the user's.
  useEffect(() => {
    if (fitted.current || !view.current) return
    const vehicles = markers.map((marker) => marker.position)
    const surfaces = areas.flatMap((area) => boundsOf(area.shape))
    // What is being drawn matters more than the vehicles around it; elsewhere, less.
    const [first, second] = onPick
      ? [[...surfaces, ...handles.map((handle) => handle.position)], vehicles]
      : [
          [
            ...vehicles,
            ...places.map((entry) => entry.position),
            ...lines.flatMap((line) => line.points),
          ],
          surfaces,
        ]
    const shown = first.length > 0 ? first : second
    if (shown.length === 0) return
    // The rest may only have loaded first; then what matters is still to come.
    fitted.current = first.length > 0 || onPick !== undefined
    view.current.map.fitBounds(L.latLngBounds(shown), {
      paddingTopLeft: [48, 48],
      // Names stand to the right of their places.
      paddingBottomRight: [
        Math.max(48, ...places.map(({ label: name }) => Math.min(160, 32 + name.length * 7))),
        48,
      ],
      maxZoom: FOCUS_ZOOM,
      animate: false,
    })
  }, [areas, handles, markers, places, lines, onPick])

  const known = useRef(markers)
  useEffect(() => {
    known.current = markers
  }, [markers])
  useEffect(() => {
    const chosen = known.current.find((marker) => marker.id === selected)
    const map = view.current?.map
    if (!chosen || !map) return
    map.setView(chosen.position, Math.max(map.getZoom(), 11))
  }, [selected])

  return (
    <div
      ref={box}
      className={['map', inline && 'map--inline', onPick && 'map--pick'].filter(Boolean).join(' ')}
      role="region"
      aria-label={label}
    />
  )
}
