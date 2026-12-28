// Who the machine is (`GET /api/machines/{id}`): name, id, source, whether it is simulated, its
// sensors and the range of stored readings. Presentational: the page owns the fetch.
import type { MachineDetail } from './machineApi'

export type IdentityLoad =
  | { kind: 'loading' }
  | { kind: 'not-found' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; machine: MachineDetail }

type Props = { load: IdentityLoad; onRetry: () => void }

export default function MachineIdentity({ load, onRetry }: Props) {
  return (
    <section aria-labelledby="identity-title">
      <h2 id="identity-title">
        Machine <span className="badge historical">Historical</span>
      </h2>

      {load.kind === 'loading' && <p>Loading the machine…</p>}

      {load.kind === 'error' && (
        <div role="alert" className="error">
          <p>Could not load the machine ({load.message}).</p>
          <button type="button" onClick={onRetry}>
            Retry
          </button>
        </div>
      )}

      {load.kind === 'ready' && (
        <dl className="facts">
          <dt>Name</dt>
          <dd>{load.machine.name}</dd>
          <dt>Id</dt>
          <dd>{load.machine.machine_id}</dd>
          <dt>Source</dt>
          <dd>
            {load.machine.source}{' '}
            <span className="badge historical">
              {load.machine.simulated ? 'Simulated machine' : 'Recorded dataset, replayed'}
            </span>
          </dd>
          <dt>Analog sensors</dt>
          <dd className="sensor-names">{load.machine.sensors.analog.join(', ')}</dd>
          <dt>Digital sensors</dt>
          <dd className="sensor-names">{load.machine.sensors.digital.join(', ')}</dd>
          <dt>Stored readings (UTC)</dt>
          <dd>
            {load.machine.first_reading
              ? `${load.machine.first_reading} – ${load.machine.last_reading}`
              : 'none stored'}
          </dd>
        </dl>
      )}
    </section>
  )
}
