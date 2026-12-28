// What a mart-backed section shows until its data is ready: loading, marts not built, or an error
// with Retry.
import type { MartsLoad } from './useMarts'

type Props = {
  load: MartsLoad<unknown>
  /** What is being loaded, e.g. "daily metrics". */
  what: string
  onRetry: () => void
}

export default function MartsState({ load, what, onRetry }: Props) {
  if (load.kind === 'loading') return <p>Loading {what}…</p>
  if (load.kind === 'not-built') {
    return (
      <p className="note">
        The daily analytics are not built yet. Run the ELT chain (<code>iip_elt</code> in Airflow)
        to build the marts.
      </p>
    )
  }
  if (load.kind === 'error') {
    return (
      <div role="alert" className="error">
        <p>
          Could not load the {what} ({load.message}).
        </p>
        <button type="button" onClick={onRetry}>
          Retry
        </button>
      </div>
    )
  }
  return null
}
