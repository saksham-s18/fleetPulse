import type { ComponentProps, ReactNode } from 'react'
import { Link } from 'react-router'

type Look = 'default' | 'primary' | 'danger' | 'quiet'

interface Appearance {
  look?: Look | undefined
  small?: boolean | undefined
}

function classes({ look = 'default', small }: Appearance, extra?: string) {
  return ['button', look !== 'default' && `button--${look}`, small && 'button--small', extra]
    .filter(Boolean)
    .join(' ')
}

export function Button({
  look,
  small,
  className,
  type = 'button',
  ...rest
}: ComponentProps<'button'> & Appearance) {
  return <button type={type} className={classes({ look, small }, className)} {...rest} />
}

/** A button that shows only an icon; `label` is what it is called. */
export function IconButton({
  label,
  children,
  ...rest
}: { label: string; children: ReactNode } & Omit<ComponentProps<typeof Button>, 'children'>) {
  return (
    <Button className="button--icon" aria-label={label} title={label} look="quiet" {...rest}>
      {children}
    </Button>
  )
}

export function ButtonLink({
  look,
  small,
  className,
  ...rest
}: ComponentProps<typeof Link> & Appearance) {
  return <Link className={classes({ look, small }, className)} {...rest} />
}
