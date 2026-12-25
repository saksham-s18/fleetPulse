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

interface Props {
  label: string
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

export function MapView({
  label,
  markers = NONE,
  lines = NONE,
  places = NONE,
  selected = null,
  onSelect,
  inline = false,
}: Props) {
  const box = useRef<HTMLDivElement>(null)
  const view = useRef<{ map: L.Map; markers: L.LayerGroup; lines: L.LayerGroup } | null>(null)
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
      lines: L.layerGroup().addTo(map),
      markers: L.layerGroup().addTo(map),
    }
    map.on('moveend zoomend', () => redraw.current())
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

  // Everything in view once, when there is something; afterwards the map is the user's.
  useEffect(() => {
    if (fitted.current || !view.current) return
    const points = [
      ...markers.map((marker) => marker.position),
      ...places.map((entry) => entry.position),
      ...lines.flatMap((line) => line.points),
    ]
    if (points.length === 0) return
    fitted.current = true
    view.current.map.fitBounds(L.latLngBounds(points), {
      padding: [48, 48],
      maxZoom: FOCUS_ZOOM,
      animate: false,
    })
  }, [markers, places, lines])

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
      className={inline ? 'map map--inline' : 'map'}
      role="region"
      aria-label={label}
    />
  )
}
