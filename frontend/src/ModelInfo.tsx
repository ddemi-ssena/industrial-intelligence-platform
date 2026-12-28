// The model behind the scores (`GET /api/models/performance`): the champion and every registered
// version with its run's key metrics. Read from the MLflow registry on load and on Retry.
import type { ModelPerformance } from './anomalyApi'

export type ModelLoad =
  | { kind: 'loading' }
  | { kind: 'not-configured' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; performance: ModelPerformance }

type Props = { load: ModelLoad; onRetry: () => void }

const METRICS = [
  ['event_recall', 'Event recall'],
  ['false_positive_rate', 'False positive rate'],
  ['threshold', 'Threshold'],
] as const

function metric(value: number | null | undefined): string {
  return value === null || value === undefined ? '—' : String(Number(value.toFixed(4)))
}

export default function ModelInfo({ load, onRetry }: Props) {
  const champion =
    load.kind === 'ready'
      ? load.performance.versions.find((v) => v.version === load.performance.champion_version)
      : undefined
  return (
    <section aria-labelledby="model-title" className="wide">
      <h2 id="model-title">Model</h2>

      {load.kind === 'loading' && <p>Loading the model registry…</p>}

      {load.kind === 'not-configured' && (
        <p className="note">
          The model registry is not configured for the API. Set <code>MLFLOW_TRACKING_URI</code> and
          restart <code>iip-api</code> to see the models.
        </p>
      )}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the model registry ({load.message}).</p>
          <button type="button" onClick={onRetry}>
            Retry
          </button>
        </div>
      )}

      {load.kind === 'ready' &&
        (load.performance.versions.length === 0 ? (
          <p>No model registered yet.</p>
        ) : (
          <>
            <p>
              {load.performance.model_name}:{' '}
              {champion
                ? `champion v${champion.version} (${champion.family ?? 'unknown family'})`
                : 'no champion version'}
            </p>
            <p className="note">Scores from different model versions are not comparable.</p>
            <div className="scroll-x">
              <table>
                <caption>Registered versions, newest first</caption>
                <thead>
                  <tr>
                    <th scope="col">Version</th>
                    <th scope="col">Family</th>
                    <th scope="col">Status</th>
                    <th scope="col">Registered (UTC)</th>
                    {METRICS.map(([key, label]) => (
                      <th scope="col" key={key}>
                        {label}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {load.performance.versions.map((v) => (
                    <tr key={v.version}>
                      <th scope="row">
                        v{v.version}
                        {v.is_champion && ' (champion)'}
                      </th>
                      <td>{v.family ?? '—'}</td>
                      <td>{v.status}</td>
                      <td>{v.created_at}</td>
                      {METRICS.map(([key]) => (
                        <td key={key}>{metric(v.metrics[key])}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        ))}
    </section>
  )
}
