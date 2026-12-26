import { createBrowserRouter } from 'react-router'
import { RouterProvider } from 'react-router/dom'
import { SessionProvider } from '@/auth/SessionProvider'
import { config } from '@/config'
import { InvitationPage } from '@/features/invitation/InvitationPage'
import { RegistrationPage } from '@/features/registration/RegistrationPage'
import { routes } from './routes'

const router = createBrowserRouter(routes)

export function App() {
  // These work without an account, so they come before signing in and choosing an organization.
  if (window.location.pathname === '/invitation')
    return <InvitationPage onDone={() => window.location.replace('/')} />
  if (window.location.pathname === '/register' && config().selfRegistration)
    return <RegistrationPage onDone={() => window.location.replace('/')} />
  return (
    <SessionProvider>
      <RouterProvider router={router} />
    </SessionProvider>
  )
}
