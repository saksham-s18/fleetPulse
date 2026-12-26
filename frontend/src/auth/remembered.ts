const SELECTED = 'fleetpulse.organization'

/** This tab's organization, or the one used last: two tabs may show two of them. */
export function rememberedOrganization() {
  return sessionStorage.getItem(SELECTED) ?? localStorage.getItem(SELECTED)
}

export function rememberOrganization(id: string | null) {
  for (const storage of [sessionStorage, localStorage]) {
    if (id === null) storage.removeItem(SELECTED)
    else storage.setItem(SELECTED, id)
  }
}
