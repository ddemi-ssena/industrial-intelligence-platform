// The sensor context of one anomaly: the reading's identity, score and model, and every sensor
// value the scorer stored with it (or a live event's `sensor_data`).
import { Link } from 'react-router'
import type { AnomalyRecord } from './anomalyApi'
import { DETAILS_ID } from './AnomalyList'
import { formatValue } from './liveApi'
import type { Machine } from './overviewApi'

type Props = {
  anomaly: AnomalyRecord
  machine: Machine | undefined
  onClose: () => void
}

export default function AnomalyDetails({ anomaly, machine, onClose }: Props) {
  return (
    <section id={DETAILS_ID} aria-labelledby="anomaly-details-title" className="wide">
      <h2 id="anomaly-details-title">Sensor context</h2>
      <dl className="facts">
        <dt>Reading time (UTC)</dt>
        <dd>{anomaly.timestamp}</dd>
        <dt>Machine</dt>
        <dd>
          <Link to={`/machines/${encodeURIComponent(anomaly.machine_id)}`}>
            {machine?.name ?? anomaly.machine_id}
          </Link>
        </dd>
        <dt>Event id</dt>
        <dd>{anomaly.event_id}</dd>
        <dt>Score</dt>
        <dd>{anomaly.score.toFixed(3)}</dd>
        <dt>Model</dt>
        <dd>
          {anomaly.model_name} v{anomaly.model_version}
        </dd>
      </dl>
      <table>
        <caption>Sensor values of the reading</caption>
        <thead>
          <tr>
            <th scope="col">Sensor</th>
            <th scope="col">Value</th>
          </tr>
        </thead>
        <tbody>
          {Object.entries(anomaly.sensors).map(([name, value]) => (
            <tr key={name}>
              <th scope="row">{name}</th>
              <td>{formatValue(value)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <button type="button" onClick={onClose}>
        Hide sensors
      </button>
    </section>
  )
}
