/** Hands a file to the browser's own download. */
export function saveFile(blob: Blob, filename: string) {
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = filename
  document.body.append(link)
  link.click()
  link.remove()
  // The browser has taken over once the click was handled.
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}
