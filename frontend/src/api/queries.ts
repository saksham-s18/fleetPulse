import {
  keepPreviousData,
  QueryClient,
  useMutation,
  useQuery,
  useQueryClient,
  type UseQueryOptions,
} from '@tanstack/react-query'
import { useToast } from '@/components/toast'
import { ApiError } from './errors'

/** Worth another try: the answer may be different in a moment. */
function transient(error: unknown): boolean {
  return error instanceof ApiError && (error.status === 0 || error.status >= 502)
}

/**
 * A cache for one user in one organization. Switching either starts with a new one,
 * so data of one organization can never appear in another.
 */
export function createQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 15_000,
        retry: (failures, error) => transient(error) && failures < 2,
        retryDelay: (attempt, error) =>
          error instanceof ApiError && error.retryAfter !== null
            ? Math.min(error.retryAfter, 30) * 1000
            : 500 * 2 ** attempt,
      },
      // A change that may have arrived is never sent again without being asked.
      mutations: { retry: false },
    },
  })
}

/** Tells when the API refused something: the role may have changed since the sign-in. */
export function onRefusal(client: QueryClient, refused: () => void): () => void {
  const refusal = (error: unknown) => error instanceof ApiError && error.status === 403
  const stops = [
    client.getQueryCache().subscribe((event) => {
      if (event.type === 'updated' && event.action.type === 'error' && refusal(event.action.error))
        refused()
    }),
    client.getMutationCache().subscribe((event) => {
      if (event.type === 'updated' && event.action.type === 'error' && refusal(event.action.error))
        refused()
    }),
  ]
  return () => stops.forEach((stop) => stop())
}

type Extra<T> = Omit<UseQueryOptions<T>, 'queryKey' | 'queryFn' | 'placeholderData'>

/** Reads from the API. While filters or pages change, the old rows stay, dimmed. */
export function useRead<T>(
  key: readonly unknown[],
  read: (signal: AbortSignal) => Promise<T>,
  options: Extra<T> & { keep?: boolean } = {},
) {
  const { keep = false, ...rest } = options
  return useQuery<T>({
    queryKey: key,
    queryFn: ({ signal }) => read(signal),
    ...(keep ? { placeholderData: keepPreviousData } : {}),
    ...rest,
  })
}

/**
 * Changes something, says that it worked, and reloads what is on screen: what else a
 * change affects (a shipment's status, its assignment, the counts) is for the API to know.
 */
export function useChange<Input, Result>(
  change: (input: Input) => Promise<Result>,
  done?: string | ((result: Result, input: Input) => string),
) {
  const client = useQueryClient()
  const toast = useToast()
  return useMutation<Result, unknown, Input>({
    mutationFn: change,
    onSuccess: async (result, input) => {
      if (done) toast(typeof done === 'string' ? done : done(result, input))
      await client.invalidateQueries()
    },
  })
}

/** Like `useChange`, for a plain button: a failure is shown as a message. */
export function useCommand<Input, Result>(
  change: (input: Input) => Promise<Result>,
  done?: string | ((result: Result, input: Input) => string),
) {
  const toast = useToast()
  const mutation = useChange(change, done)
  return {
    busy: mutation.isPending,
    run: (input: Input) =>
      mutation.mutate(input, {
        onError: (error) =>
          toast(
            error instanceof ApiError ? error.message : 'Something went wrong. Try again.',
            'critical',
          ),
      }),
  }
}
