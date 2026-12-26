import { useMemo } from 'react'
import { useAccess } from '@/auth/access'
import type { MapMarker } from './MapView'
import { markerOf, useFleet } from './useFleet'

/** Where the vehicles are, to draw something in relation to them. */
export function useAround(): MapMarker[] {
  const { can } = useAccess()
  const { entries } = useFleet(can('location:read', 'vehicle:read'))
  return useMemo(() => entries.flatMap((entry) => markerOf(entry) ?? []), [entries])
}
