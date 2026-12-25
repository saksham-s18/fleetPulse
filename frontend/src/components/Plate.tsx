import { Link } from 'react-router'

export function Plate({
  registration,
  to,
  large = false,
}: {
  registration: string
  to?: string
  large?: boolean
}) {
  const className = large ? 'plate plate--large' : 'plate'
  return to ? (
    <Link className={className} to={to}>
      {registration}
    </Link>
  ) : (
    <span className={className}>{registration}</span>
  )
}
