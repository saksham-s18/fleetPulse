import type { ReactNode } from 'react'
import { useParams } from 'react-router'
import type { Permission } from '@/api/types'
import { useAccess } from '@/auth/access'
import { Guard, NotFoundPage } from '@/app/Guard'
import { Page, Tabs } from '@/components/Page'
import { usePeriod } from './period'
import { PeriodFilter } from './PeriodFilter'
import {
  DriverSection,
  FleetSection,
  OverviewSection,
  RouteSection,
  ShipmentSection,
  type SectionProps,
} from './sections'

const SECTIONS: {
  name: string
  label: string
  needs: Permission[]
  render: (props: SectionProps) => ReactNode
}[] = [
  {
    name: '',
    label: 'Overview',
    needs: ['vehicle:read', 'shipment:read', 'driver:read', 'route:read'],
    render: (props) => <OverviewSection {...props} />,
  },
  {
    name: 'fleet',
    label: 'Fleet',
    needs: ['vehicle:read'],
    render: (props) => <FleetSection {...props} />,
  },
  {
    name: 'shipments',
    label: 'Shipments',
    needs: ['shipment:read'],
    render: (props) => <ShipmentSection {...props} />,
  },
  {
    name: 'drivers',
    label: 'Drivers',
    needs: ['driver:read', 'shipment:read'],
    render: (props) => <DriverSection {...props} />,
  },
  {
    name: 'routes',
    label: 'Routes',
    needs: ['route:read', 'shipment:read', 'history:read'],
    render: (props) => <RouteSection {...props} />,
  },
]

export function AnalyticsPage() {
  const { section = '' } = useParams()
  const { can } = useAccess()
  const state = usePeriod()
  const chosen = SECTIONS.find((item) => item.name === section)
  if (!chosen) return <NotFoundPage />
  return (
    <Guard needs={chosen.needs}>
      <Page title="Analytics">
        <Tabs
          label="Analytics"
          tabs={SECTIONS.filter((item) => can(...item.needs)).map(({ name, label }) => ({
            to: `/analytics${name && `/${name}`}${state.search}`,
            label,
            end: name === '',
          }))}
        />
        <PeriodFilter state={state} grouped={section === ''} />
        {state.period.problem === null && chosen.render({ state })}
      </Page>
    </Guard>
  )
}
