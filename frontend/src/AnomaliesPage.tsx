// The Anomaly Detection page at `/anomalies` (feature 24): the anomaly list with live events,
// the sensor context of a selected anomaly, the model registry and the daily anomaly trends.
// One live stream; on every (re)connect the first page is refetched and merged in, because
// pub/sub drops what a disconnected client missed.
import { useCallback, useEffect, useState } from 'react'
import {
  fetchAnomalies,
  fetchModelPerformance,
  fromEvent,
  isRegistryNotConfigured,
  mergeAnomalies,
} from './anomalyApi'
import AnomalyDetails from './AnomalyDetails'
import AnomalyList, { type ListLoad } from './AnomalyList'
import AnomalyTrends from './AnomalyTrends'
import { errorMessage } from './liveApi'
import ModelInfo, { type ModelLoad } from './ModelInfo'
import { fetchMachines, type Machine } from './overviewApi'
import { CONNECTION_TEXT, useLiveStream } from './useLiveStream'

export default function AnomaliesPage() {
  const [list, setList] = useState<ListLoad>({ kind: 'loading' })
  const [model, setModel] = useState<ModelLoad>({ kind: 'loading' })
  const [machines, setMachines] = useState<Record<string, Machine>>({})
  const [selected, setSelected] = useState<string | null>(null)

  // The newest page, merged into what is loaded: older pages already shown stay.
  const refreshList = useCallback(
    () =>
      fetchAnomalies().then(
        (page) =>
          setList((current) =>
            current.kind === 'ready'
              ? {
                  ...current,
                  items: mergeAnomalies(current.items, page.items),
                  // The loaded rows reach at least as far back as this page.
                  next: current.items.length ? current.next : page.next_cursor,
                  refreshError: null,
                }
              : {
                  kind: 'ready',
                  items: page.items,
                  next: page.next_cursor,
                  loadingMore: false,
                  moreError: null,
                  refreshError: null,
                },
          ),
        (error: unknown) => {
          const message = errorMessage(error)
          setList((current) =>
            current.kind === 'ready' ? { ...current, refreshError: message } : { kind: 'error', message },
          )
        },
      ),
    [],
  )

  const loadOlder = useCallback((cursor: string) => {
    setList((current) =>
      current.kind === 'ready' ? { ...current, loadingMore: true, moreError: null } : current,
    )
    void fetchAnomalies(cursor).then(
      (page) =>
        setList((current) =>
          current.kind === 'ready'
            ? {
                ...current,
                items: mergeAnomalies(current.items, page.items),
                next: page.next_cursor,
                loadingMore: false,
              }
            : current,
        ),
      (error: unknown) =>
        setList((current) =>
          current.kind === 'ready'
            ? { ...current, loadingMore: false, moreError: errorMessage(error) }
            : current,
        ),
    )
  }, [])

  const loadModel = useCallback(
    () =>
      fetchModelPerformance().then(
        (performance) => setModel({ kind: 'ready', performance }),
        (error: unknown) =>
          setModel(
            isRegistryNotConfigured(error)
              ? { kind: 'not-configured' }
              : { kind: 'error', message: errorMessage(error) },
          ),
      ),
    [],
  )

  const connection = useLiveStream({
    onOpen: () => void refreshList(),
    onAnomaly: (event) =>
      setList((current) =>
        current.kind === 'ready'
          ? { ...current, items: mergeAnomalies(current.items, [fromEvent(event)]) }
          : current,
      ),
  })

  useEffect(() => {
    void refreshList()
    void loadModel()
    void fetchMachines().then(
      (items) => setMachines(Object.fromEntries(items.map((m) => [m.machine_id, m]))),
      () => {}, // names are optional; the list shows the ids
    )
  }, [refreshList, loadModel])

  const selectedAnomaly =
    list.kind === 'ready' ? list.items.find((a) => a.anomaly_id === selected) : undefined

  return (
    <>
      <p role="status" aria-live="polite" className={`connection ${connection}`}>
        {CONNECTION_TEXT[connection]}
      </p>
      <div className="anomalies">
        <AnomalyList
          load={list}
          machines={machines}
          championVersion={model.kind === 'ready' ? model.performance.champion_version : null}
          selected={selected}
          onRetry={() => {
            setList({ kind: 'loading' })
            void refreshList()
          }}
          onLoadOlder={loadOlder}
          onSelect={setSelected}
        />
        {selectedAnomaly && (
          <AnomalyDetails
            anomaly={selectedAnomaly}
            machine={machines[selectedAnomaly.machine_id]}
            onClose={() => setSelected(null)}
          />
        )}
        <ModelInfo
          load={model}
          onRetry={() => {
            setModel({ kind: 'loading' })
            void loadModel()
          }}
        />
        <AnomalyTrends />
      </div>
    </>
  )
}
