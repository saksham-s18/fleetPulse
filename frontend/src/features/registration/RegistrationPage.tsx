import { call, publicApi, session } from '@/api/client'
import { NEW_PASSWORD } from '@/auth/explain'
import { rememberOrganization } from '@/auth/remembered'
import { EntityForm } from '@/components/Form'
import { useTitle } from '@/components/Page'

/** Creates an organization together with the account of its first owner. */
export function RegistrationPage({ onDone }: { onDone: () => void }) {
  useTitle('Create an organization')
  return (
    <main className="standalone">
      <div className="standalone__box">
        <h1>Create an organization</h1>
        <p>You become its owner. Everybody else is invited from within.</p>
        <EntityForm
          groups={[
            {
              fields: [
                {
                  name: 'organization.name',
                  label: 'Name of the organization',
                  required: true,
                  maxLength: 200,
                  wide: true,
                },
                {
                  name: 'email',
                  label: 'Your e-mail',
                  kind: 'email',
                  required: true,
                  autoComplete: 'username',
                  wide: true,
                },
                {
                  name: 'password',
                  label: 'Choose a password',
                  kind: 'new-password',
                  required: true,
                  ...NEW_PASSWORD,
                  wide: true,
                },
              ],
            },
          ]}
          action="Create organization"
          onSubmit={async ({ 'organization.name': name, email, password }) => {
            const { organization } = await call(
              publicApi.POST('/api/v1/organizations/register', {
                body: { organization: { name: name.trim() }, email, password },
              }),
            )
            // This browser's own session, with the cookie that keeps it.
            rememberOrganization(organization.id)
            // Without one the sign-in page comes next: the account exists already.
            await session.signIn(email, password).catch(() => undefined)
            onDone()
          }}
        />
        <p className="muted">
          Do you have an account? <a href="/">Sign in</a>
        </p>
      </div>
    </main>
  )
}
