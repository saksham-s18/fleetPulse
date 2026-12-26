import { fireEvent, render, screen } from '@testing-library/react'
import { beforeEach, expect, it, vi } from 'vitest'
import { MapView, type MapArea, type MapMarker } from './MapView'

vi.mock('@/config', () => ({ config: () => ({ mapTiles: null }) }))

beforeEach(() => {
  // A page without layout gives the map no size, and nothing would be in view.
  vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(800)
  vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(600)
})

const yard: MapArea = {
  id: 'yard',
  label: 'Yard',
  shape: { kind: 'circle', center: [52.5, 13.4], radius: 500 },
  active: true,
}
const vans: MapMarker[] = [
  { lat: 48.1, lng: 11.6, id: 'Munich' },
  { lat: 53.5, lng: 10, id: 'Hamburg' },
].map(({ lat, lng, id }) => ({
  id,
  position: [lat, lng],
  label: id,
  note: 'Live',
  freshness: 'live',
  heading: null,
}))
const map = (props: { areas: MapArea[]; markers: MapMarker[] }) => (
  <MapView label="Fleet" onSelect={() => undefined} {...props} />
)

it('shows the whole fleet, also when the geofences were there first', () => {
  const { rerender } = render(map({ areas: [yard], markers: [] }))
  rerender(map({ areas: [yard], markers: vans }))
  expect(screen.getByRole('button', { name: 'Munich, Live' })).toBeInTheDocument()
  expect(screen.getByRole('button', { name: 'Hamburg, Live' })).toBeInTheDocument()
})

it('stays where somebody has moved it', () => {
  const { rerender } = render(map({ areas: [yard], markers: [] }))
  fireEvent.pointerDown(screen.getByRole('region', { name: 'Fleet' }))
  rerender(map({ areas: [yard], markers: vans }))
  expect(screen.queryByRole('button', { name: 'Munich, Live' })).toBeNull()
})

it('takes a press on a vehicle for its place while somebody is drawing', () => {
  const picked = vi.fn()
  render(<MapView label="Draw" markers={vans} onPick={picked} />)
  fireEvent.click(screen.getByRole('img', { name: 'Hamburg, Live' }))
  expect(picked).toHaveBeenCalledTimes(1)
  expect(picked.mock.calls[0]?.[0]).toEqual([53.5, 10])
})
