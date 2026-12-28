// The Machine Monitoring page at `/machines/:machineId` (feature 23): identity, live operating
// state and sensor values, health indicators and the stored reading history. One live stream
// feeds the live sections; they refetch on every (re)connect and every 30 s.
import { useCallback, useEffect, useState } from 'react'
import { Link, useParams } from 'react-router'
import HealthIndicators from './HealthIndicators'
import { errorMessage, HttpError, REFRESH_MS } from './liveApi'
import LiveStatus from './LiveStatus'
import MachineIdentity, { type IdentityLoad } from './MachineIdentity'
import { fetchMachine } from './machineApi'
import ReadingHistory from './ReadingHistory'
import { CONNECTION_TEXT, useLiveStream } from './useLiveStream'
import { useMachineStatus } from './useMachineStatus'

/** The route element: a new machine id starts a fresh page (state, stream and fetches). */
export function MachineRoute() {
  const { machineId = '' } = useParams()
  return <MachineMonitoring key={machineId} machineId={machineId} />
}

function MachineLive({ machineId }: { machineId: string }) {
  const status = useMachineStatus(machineId)
  const { refresh } = status
  // Anomaly events move the count up before the next refetch reports it; a refetch that read
  // Redis before them never moves it down.
  const [anomalyFloor, setAnomalyFloor] = useState(0)
  const fetchedAnomalies = status.load.kind === 'ready' ? status.load.status.anomaly_count : null

  const connection = useLiveStream({
    onOpen: () => void refresh(),
    onReading: status.onReading,
    onAnomaly: (anomaly) => {
      if (anomaly.machine_id !== machineId) return
      setAnomalyFloor((floor) => Math.max(floor, fetchedAnomalies ?? 0) + 1)
    },
  })

  useEffect(() => {
    void refresh()
    const timer = setInterval(() => void refresh(), REFRESH_MS)
    return () => clearInterval(timer)
  }, [refresh])

  return (
    <>
      <p role="status" aria-live="polite" className={`connection ${connection}`}>
        {CONNECTION_TEXT[connection]}
      </p>
      <div className="machine">
        <LiveStatus load={status.load} onRetry={() => void refresh()} showCompressor />
        <HealthIndicators
          machineId={machineId}
          status={status.load}
          anomalies={fetchedAnomalies === null ? null : Math.max(fetchedAnomalies, anomalyFloor)}
        />
      </div>
    </>
  )
}

export default function MachineMonitoring({ machineId }: { machineId: string }) {
  const [identity, setIdentity] = useState<IdentityLoad>({ kind: 'loading' })

  const loadIdentity = useCallback(
    () =>
      fetchMachine(machineId).then(
        (machine) => setIdentity({ kind: 'ready', machine }),
        (error: unknown) =>
          setIdentity(
            error instanceof HttpError && error.status === 404
              ? { kind: 'not-found' }
              : { kind: 'error', message: errorMessage(error) },
          ),
      ),
    [machineId],
  )

  useEffect(() => {
    void loadIdentity()
  }, [loadIdentity])

  if (identity.kind === 'not-found') {
    return (
      <section aria-labelledby="unknown-title">
        <h2 id="unknown-title">Unknown machine: {machineId}</h2>
        <p>
          <Link to="/">Back to the Overview</Link>
        </p>
      </section>
    )
  }

  const sensors =
    identity.kind === 'ready'
      ? [...identity.machine.sensors.analog, ...identity.machine.sensors.digital]
      : null

  return (
    <div className="machine-page">
      <MachineIdentity load={identity} onRetry={() => void loadIdentity()} />
      <MachineLive machineId={machineId} />
      <ReadingHistory machineId={machineId} sensors={sensors} />
    </div>
  )
}
