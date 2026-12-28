// The Overview page at `/` (feature 22): one live stream feeds every live section. The live
// sections refetch on every stream (re)connect (pub/sub is fire-and-forget) and the status and
// key figures also every 30 s; the trends come from the marts and are fetched once.
import { useCallback, useEffect } from 'react'
import Kpis from './Kpis'
import { REFRESH_MS } from './liveApi'
import LiveStatus from './LiveStatus'
import RecentAnomalies from './RecentAnomalies'
import Trends from './Trends'
import { CONNECTION_TEXT, useLiveStream } from './useLiveStream'
import { useMachineStatus } from './useMachineStatus'
import { useRecentAnomalies } from './useRecentAnomalies'
import { useSummary } from './useSummary'

export default function Overview() {
  const status = useMachineStatus()
  const summary = useSummary()
  const recent = useRecentAnomalies()
  const { refresh: refreshStatus } = status
  const { refresh: refreshSummary, loadMachines } = summary
  const { refresh: refreshRecent } = recent

  const refreshLive = useCallback(() => {
    void refreshStatus()
    void refreshSummary()
  }, [refreshStatus, refreshSummary])

  const connection = useLiveStream({
    onOpen: () => {
      refreshLive()
      void refreshRecent()
    },
    onReading: (delta) => {
      status.onReading(delta)
      summary.onReading(delta)
    },
    onAnomaly: (anomaly) => {
      summary.onAnomaly()
      recent.onAnomaly(anomaly)
    },
  })

  useEffect(() => {
    refreshLive()
    void refreshRecent()
    void loadMachines()
    const timer = setInterval(refreshLive, REFRESH_MS)
    return () => clearInterval(timer)
  }, [refreshLive, refreshRecent, loadMachines])

  return (
    <>
      <p role="status" aria-live="polite" className={`connection ${connection}`}>
        {CONNECTION_TEXT[connection]}
      </p>
      <div className="overview">
        <Kpis load={summary.load} machines={summary.machines} onRetry={() => void refreshSummary()} />
        <LiveStatus load={status.load} onRetry={() => void refreshStatus()} />
        <Trends />
        <RecentAnomalies
          load={recent.load}
          machines={summary.machines}
          onRetry={() => void refreshRecent()}
        />
      </div>
    </>
  )
}
