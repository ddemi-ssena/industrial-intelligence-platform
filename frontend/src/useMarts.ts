// One read of a mart-backed endpoint: on load and on Retry, never on a live event, because the
// marts change only when the ELT chain runs. `fetcher` must be stable
// (module-level or from `useCallback`).
import { useCallback, useEffect, useState } from 'react'
import { errorMessage } from './liveApi'
import { isNotBuilt } from './overviewApi'

export type MartsLoad<T> =
  | { kind: 'loading' }
  | { kind: 'not-built' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; data: T }

export function useMarts<T>(fetcher: () => Promise<T>) {
  const [load, setLoad] = useState<MartsLoad<T>>({ kind: 'loading' })

  const refresh = useCallback(
    () =>
      fetcher().then(
        (data) => setLoad({ kind: 'ready', data }),
        (error: unknown) =>
          setLoad(
            isNotBuilt(error) ? { kind: 'not-built' } : { kind: 'error', message: errorMessage(error) },
          ),
      ),
    [fetcher],
  )

  useEffect(() => {
    void refresh()
  }, [refresh])

  const retry = useCallback(() => {
    setLoad({ kind: 'loading' })
    void refresh()
  }, [refresh])

  return { load, retry }
}
