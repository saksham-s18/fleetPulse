import { useState } from 'react'
import { session } from '@/api/client'
import type { SessionEnd } from '@/api/session'
import { Button } from '@/components/Button'
import { useTitle } from '@/components/Page'
import { Notice } from '@/components/States'
import { config } from '@/config'
import { explainSignIn } from './explain'

const REASONS: Partial<Record<SessionEnd, string>> = {
  expired: 'Your session has ended. Sign in again to go on where you were.',
  'signed-out': 'You are signed out.',
}

export function LoginPage({
  reason,
  onSignedIn,
}: {
  reason: SessionEnd | null
  onSignedIn: () => void
}) {
  useTitle('Sign in')
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [busy, setBusy] = useState(false)
  const [problem, setProblem] = useState<string | null>(null)

  async function signIn() {
    setBusy(true)
    setProblem(null)
    try {
      await session.signIn(email, password)
      onSignedIn()
    } catch (error) {
      setPassword('')
      setBusy(false)
      setProblem(explainSignIn(error))
    }
  }

  const notice = reason && REASONS[reason]
  return (
    <main className="standalone">
      <div className="standalone__box">
        <h1>Sign in to FleetPulse</h1>
        {notice && <Notice>{notice}</Notice>}
        <form
          className="form"
          onSubmit={(event) => {
            event.preventDefault()
            void signIn()
          }}
        >
          <div className="field">
            <label className="field__label" htmlFor="email">
              E-mail
            </label>
            <input
              id="email"
              className="input"
              type="email"
              autoComplete="username"
              required
              autoFocus
              value={email}
              onChange={(event) => setEmail(event.target.value)}
            />
          </div>
          <div className="field">
            <label className="field__label" htmlFor="password">
              Password
            </label>
            <input
              id="password"
              className="input"
              type="password"
              autoComplete="current-password"
              required
              value={password}
              onChange={(event) => setPassword(event.target.value)}
            />
          </div>
          {problem && (
            <p role="alert" className="field__error">
              {problem}
            </p>
          )}
          <Button type="submit" look="primary" disabled={busy}>
            {busy ? 'Signing in…' : 'Sign in'}
          </Button>
        </form>
        <p className="muted">
          Invited? <a href="/invitation">Enter your invitation</a>. For anything else, an owner or
          admin of your organization can help.
        </p>
        {config().selfRegistration && (
          <p className="muted">
            New to FleetPulse? <a href="/register">Create an organization</a>.
          </p>
        )}
      </div>
    </main>
  )
}
