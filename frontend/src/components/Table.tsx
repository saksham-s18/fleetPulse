import { ArrowDown, ArrowUp, ChevronLeft, ChevronRight } from 'lucide-react'
import type { ReactNode } from 'react'
import type { PageOf } from '@/api/types'
import { Button } from './Button'

export interface Column<T> {
  header: string
  cell: (row: T) => ReactNode
  numeric?: boolean
  /** The name the API sorts this column by. */
  sort?: string
}

/** The first column names the row. `sort` is as the API takes it: `-trips` is descending. */
export function Table<T extends object>({
  caption,
  rows,
  columns,
  rowKey,
  sort,
  onSort,
}: {
  caption: string
  rows: readonly T[]
  columns: readonly Column<T>[]
  rowKey: (row: T) => string
  sort?: string
  onSort?: (sort: string) => void
}) {
  const [name, ...others] = columns
  if (!name) return null
  return (
    <div className="table-wrap">
      <table className="table table--stack">
        <caption className="visually-hidden">{caption}</caption>
        <thead>
          <tr>
            {columns.map((column) => (
              <th
                key={column.header}
                scope="col"
                className={column.numeric ? 'numeric' : undefined}
                aria-sort={sortState(column.sort, sort)}
              >
                {column.sort && onSort ? (
                  <button
                    type="button"
                    className="table__sort"
                    onClick={() => onSort(nextSort(column, sort))}
                  >
                    {column.header}
                    {sort === column.sort && <ArrowUp size={14} aria-hidden />}
                    {sort === `-${column.sort}` && <ArrowDown size={14} aria-hidden />}
                  </button>
                ) : (
                  column.header || <span className="visually-hidden">Actions</span>
                )}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={rowKey(row)}>
              <th scope="row">{name.cell(row)}</th>
              {others.map((column) => (
                <td
                  key={column.header}
                  className={column.numeric ? 'numeric' : undefined}
                  data-label={column.header || undefined}
                >
                  {column.cell(row)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

function sortState(name: string | undefined, sort: string | undefined) {
  if (name === undefined) return undefined
  if (sort === name) return 'ascending'
  return sort === `-${name}` ? 'descending' : 'none'
}

/** Figures are most interesting from the top, names from A. */
function nextSort<T>(column: Column<T>, sort: string | undefined): string {
  const name = column.sort ?? ''
  const [first, second] = column.numeric ? [`-${name}`, name] : [name, `-${name}`]
  return sort === first ? second : first
}

export function Pager({
  page,
  onPage,
  noun,
}: {
  page: PageOf<unknown>
  onPage: (page: number) => void
  /** Singular and plural, e.g. `['vehicle', 'vehicles']`. */
  noun: readonly [string, string]
}) {
  const from = page.total === 0 ? 0 : (page.page - 1) * page.page_size + 1
  const to = Math.min(page.page * page.page_size, page.total)
  const total = page.total.toLocaleString('en-GB')
  return (
    <nav className="pager" aria-label="Pages">
      <span>
        {page.pages > 1
          ? `${from}–${to} of ${total} ${noun[1]}`
          : `${total} ${noun[page.total === 1 ? 0 : 1]}`}
      </span>
      {page.pages > 1 && (
        <span className="actions">
          <Button small disabled={page.page <= 1} onClick={() => onPage(page.page - 1)}>
            <ChevronLeft size={16} aria-hidden />
            Previous
          </Button>
          <Button small disabled={page.page >= page.pages} onClick={() => onPage(page.page + 1)}>
            Next
            <ChevronRight size={16} aria-hidden />
          </Button>
        </span>
      )}
    </nav>
  )
}
