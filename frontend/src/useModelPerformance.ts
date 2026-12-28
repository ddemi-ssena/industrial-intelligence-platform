// The model registry's versions (`GET /api/models/performance`), read on load and on Retry.
import { useCallback, useEffect, useState } from 'react'
import { fetchModelPerformance, isRegistryNotConfigured } from './anomalyApi'
import { errorMessage } from './liveApi'
import type { ModelLoad } from './ModelInfo'

export function useModelPerformance() {
  const [load, setLoad] = useState<ModelLoad>({ kind: 'loading' })

  const refresh = useCallback(
    () =>
      fetchModelPerformance().then(
        (performance) => setLoad({ kind: 'ready', performance }),
        (error: unknown) =>
          setLoad(
            isRegistryNotConfigured(error)
              ? { kind: 'not-configured' }
              : { kind: 'error', message: errorMessage(error) },
          ),
      ),
    [],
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
