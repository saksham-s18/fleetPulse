import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { createMemoryRouter, Link } from 'react-router'
import { RouterProvider } from 'react-router/dom'
import { expect, it, vi } from 'vitest'
import { SearchFilter } from '@/components/Filters'
import { useFilters } from './hooks'

function List() {
  const { values, update } = useFilters(['q'])
  return (
    <>
      <SearchFilter
        label="Reference"
        value={values.q}
        maxLength={20}
        onChange={(q) => update({ q })}
      />
      <Link to="/one">First result</Link>
    </>
  )
}

function Switch() {
  const { values, update } = useFilters(['areas'])
  return (
    <input
      type="checkbox"
      checked={values.areas !== 'hidden'}
      onChange={(event) => update({ areas: event.target.checked ? '' : 'hidden' })}
    />
  )
}

/** A list, and a page whose code arrives when the test says so. */
function openList() {
  let arrive = () => {}
  const code = new Promise<void>((resolve) => {
    arrive = resolve
  })
  const router = createMemoryRouter(
    [
      { path: '/', element: <List /> },
      {
        path: '/one',
        lazy: async () => {
          await code
          return { element: <h1>First</h1> }
        },
      },
    ],
    { initialEntries: ['/'] },
  )
  render(<RouterProvider router={router} />)
  return { router, arrive }
}

it('keeps what was searched for in the address', async () => {
  const { router } = openList()

  await userEvent.type(screen.getByLabelText('Reference'), '4101')

  await waitFor(() => {
    expect(router.state.location.search).toBe('?q=4101')
  })
})

it('opens a result that is clicked right after typing, however slowly its page loads', async () => {
  const { router, arrive } = openList()

  await userEvent.type(screen.getByLabelText('Reference'), '4101')
  await userEvent.click(screen.getByRole('link', { name: 'First result' }))
  // Longer than the pause after which the search is applied.
  await new Promise((done) => setTimeout(done, 400))
  arrive()

  expect(await screen.findByRole('heading', { name: 'First' })).toBeVisible()
  expect(router.state.location.pathname).toBe('/one')
})

it('shows a changed filter at once, however busy the page is', async () => {
  const router = createMemoryRouter([{ path: '/', element: <Switch /> }])
  render(<RouterProvider router={router} />)
  const box = screen.getByRole<HTMLInputElement>('checkbox')
  // As in a browser, where nothing waits for React to finish.
  vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', false)

  box.click()
  // What the click itself started, but nothing that React has put off for later.
  for (let step = 0; step < 100; step += 1) await Promise.resolve()

  expect(box.checked).toBe(false)
  vi.unstubAllGlobals()
})
