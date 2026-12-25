import type { Schemas, TrendPoint } from '@/api/types'
import { useAccess } from '@/auth/access'
import { LineChart, type Series } from '@/charts/LineChart'
import type { Format } from '@/lib/format'
import type { Interval } from './period'

export function pointLabels(
  points: readonly TrendPoint[],
  interval: Interval,
  format: Format,
): string[] {
  return points.map((point) => {
    if (interval === 'month')
      return new Intl.DateTimeFormat('en-GB', {
        month: 'short',
        year: '2-digit',
        timeZone: 'UTC',
      }).format(Date.parse(point.first_day))
    return format.shortDay(point.first_day)
  })
}

type Pick = (point: TrendPoint) => number | null | undefined

/** One figure (or several of the same unit) over the periods of a trend. */
export function TrendChart({
  title,
  points,
  previous,
  interval,
  lines,
  as = 'number',
  empty = 'There is nothing to draw in this period.',
}: {
  title: string
  points: readonly TrendPoint[]
  /** The period before; drawn only with a single line, so the chart stays readable. */
  previous?: readonly TrendPoint[] | null | undefined
  interval: Interval
  lines: readonly { name: string; pick: Pick }[]
  as?: 'number' | 'percent' | 'distance'
  empty?: string
}) {
  const { format } = useAccess()
  const colors = ['series-1', 'series-2', 'series-3'] as const
  const inUnit = (value: number | null | undefined) =>
    value == null
      ? null
      : as === 'distance' && format.distanceUnit === 'mi'
        ? value / 1.609344
        : value
  const series: Series[] = lines.map(({ name, pick }, index) => ({
    name,
    color: colors[index] ?? 'series-1',
    values: points.map((point) => inUnit(pick(point))),
  }))
  const [first] = lines
  if (previous && lines.length === 1 && first) {
    series.push({
      name: 'Period before',
      color: 'series-2',
      values: points.map((_, index) => {
        const point = previous[index]
        return point ? inUnit(first.pick(point)) : null
      }),
    })
  }
  // A line along zero says less than a sentence does. A rate of zero is a result.
  const nothing = as !== 'percent' && series.every(({ values }) => values.every((value) => !value))
  if (nothing) for (const line of series) line.values = points.map(() => null)
  return (
    <LineChart
      title={as === 'distance' ? `${title} (${format.distanceUnit})` : title}
      labels={pointLabels(points, interval, format)}
      {...(interval === 'week'
        ? { names: points.map((point) => `Week from ${format.shortDay(point.first_day)}`) }
        : {})}
      series={series}
      format={(value) => (as === 'percent' ? format.percent(value) : format.number(value))}
      {...(as === 'percent' ? { max: 1, whole: false } : {})}
      runningLast={points.at(-1)?.is_complete === false}
      empty={empty}
    />
  )
}

export function FleetTrends({ trend, previous, interval }: TrendProps) {
  return (
    <>
      <TrendChart
        title="Distance"
        as="distance"
        points={trend}
        previous={previous}
        interval={interval}
        lines={[{ name: 'Distance', pick: (point) => point.distance_km }]}
        empty="No finished trip in this period."
      />
      <TrendChart
        title="Vehicles used, of those in service"
        as="percent"
        points={trend}
        previous={previous}
        interval={interval}
        lines={[{ name: 'Used', pick: used }]}
        empty="No vehicle was in service."
      />
    </>
  )
}

export function DeliveryTrends({ trend, previous, interval }: TrendProps) {
  return (
    <>
      <TrendChart
        title="Deliveries with a deadline"
        points={trend}
        interval={interval}
        lines={[
          { name: 'On time', pick: (point) => point.delivered_on_time },
          { name: 'Late', pick: (point) => point.delivered_late },
        ]}
        empty="No delivery with a deadline in this period."
      />
      <TrendChart
        title="On time, of deliveries with a deadline"
        as="percent"
        points={trend}
        previous={previous}
        interval={interval}
        lines={[{ name: 'On time', pick: onTime }]}
        empty="No delivery with a deadline in this period."
      />
    </>
  )
}

interface TrendProps {
  trend: readonly TrendPoint[]
  previous?: Schemas['Trends']['previous']
  interval: Interval
}

export const used: Pick = (point) => point.active_vehicle_rate.value
export const onTime: Pick = (point) => point.on_time_rate.value
