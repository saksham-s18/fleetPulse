/** Round axis values from 0 to at least `max`, four steps or fewer. */
export function niceTicks(max: number, whole = true): number[] {
  if (max <= 0) return [0, 1]
  const rough = max / 4
  const magnitude = 10 ** Math.floor(Math.log10(rough))
  let step = [1, 2, 5, 10].map((unit) => unit * magnitude).find((unit) => unit >= rough) ?? rough
  if (whole) step = Math.max(1, Math.round(step))
  const ticks = [0]
  while ((ticks.at(-1) ?? 0) < max - step * 1e-9) {
    // Multiplied, not added up, so 0.1 + 0.2 stays 0.3.
    ticks.push(Number((ticks.length * step).toPrecision(12)))
  }
  return ticks
}

/** Runs of indexes that have a value. */
export function segments(values: readonly (number | null)[]): number[][] {
  const runs: number[][] = []
  values.forEach((value, index) => {
    if (value === null) return
    const run = runs.at(-1)
    if (run?.at(-1) === index - 1) run.push(index)
    else runs.push([index])
  })
  return runs
}
