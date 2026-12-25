import { Download } from 'lucide-react'
import { useState } from 'react'
import { download } from '@/api/client'
import { ApiError } from '@/api/errors'
import type { Schemas } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Button } from '@/components/Button'
import { useToast } from '@/components/toast'
import type { Period } from '@/features/analytics/period'
import { saveFile } from '@/lib/save'
import { reportLabel, reportNeeds } from './kinds'

/** Saves what an API address answers as a file. */
export function useDownload() {
  const toast = useToast()
  const [busy, setBusy] = useState(false)
  return {
    busy,
    run: async (path: string) => {
      setBusy(true)
      try {
        const { blob, filename } = await download(path)
        saveFile(blob, filename)
        toast(`${filename} downloaded`)
      } catch (error) {
        toast(
          error instanceof ApiError ? error.message : 'The file could not be downloaded.',
          'critical',
        )
      } finally {
        setBusy(false)
      }
    },
  }
}

export function ExportButton({
  report,
  period,
  filters = {},
}: {
  report: Schemas['ReportKind']
  period: Period
  /** The same filters as the figures next to it. */
  filters?: Record<string, string | undefined>
}) {
  const { can } = useAccess()
  const file = useDownload()
  if (!can(...reportNeeds(report))) return null
  const query = new URLSearchParams({ from: period.from, to: period.to })
  for (const [name, value] of Object.entries(filters)) if (value) query.set(name, value)
  return (
    <Button
      disabled={file.busy || period.problem !== null}
      onClick={() => void file.run(`/api/v1/analytics/exports/${report}?${query.toString()}`)}
    >
      <Download size={16} aria-hidden />
      {file.busy ? 'Preparing…' : `${reportLabel(report)} as CSV`}
    </Button>
  )
}
