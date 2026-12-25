import { useRef } from 'react'

/**
 * A key per distinct request, so that sending the same one again after a lost answer
 * does not create a second record.
 */
export function useIdempotencyKey(): (body: unknown) => { 'Idempotency-Key': string } {
  const last = useRef<{ body: string; key: string } | null>(null)
  return (body) => {
    const text = JSON.stringify(body)
    if (last.current?.body !== text) last.current = { body: text, key: crypto.randomUUID() }
    return { 'Idempotency-Key': last.current.key }
  }
}
