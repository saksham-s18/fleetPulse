import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { createMemoryRouter, Link } from 'react-router'
import { RouterProvider } from 'react-router/dom'
import { expect, it } from 'vitest'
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
