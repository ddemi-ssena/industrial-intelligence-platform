// One /api/stream connection for a page (docs/api.md): reports the connection state, calls
// `onOpen` on every (re)connect so the page refetches what it may have missed (pub/sub is
// fire-and-forget), and hands each parsed `reading` and `anomaly` event to its handler.
import { useEffect, useRef, useState } from 'react'
import { type AnomalyEvent, type Delta, RECONNECT_MS } from './liveApi'

export type Connection = 'connecting' | 'live' | 'reconnecting'

export type StreamHandlers = {
  onOpen?: () => void
  onReading?: (delta: Delta) => void
  onAnomaly?: (anomaly: AnomalyEvent) => void
}

function parse<T>(event: Event): T | null {
  try {
    const data: unknown = JSON.parse((event as MessageEvent<string>).data)
    return data && typeof data === 'object' ? (data as T) : null
  } catch {
    return null
  }
}

export function useLiveStream(handlers: StreamHandlers): Connection {
  const [connection, setConnection] = useState<Connection>('connecting')
  // The latest handlers, without reopening the stream when the page re-renders.
  const current = useRef(handlers)
  useEffect(() => {
    current.current = handlers
  })

  useEffect(() => {
    let source: EventSource | null = null
    let retry: ReturnType<typeof setTimeout> | undefined
    let stopped = false

    const connect = () => {
      source = new EventSource('/api/stream')
      source.onopen = () => {
        setConnection('live')
        current.current.onOpen?.()
      }
      source.onerror = () => {
        setConnection('reconnecting')
        // The browser retries on its own unless the stream is CLOSED (e.g. an HTTP 503).
        if (source?.readyState === EventSource.CLOSED && !stopped) {
          source.close()
          retry = setTimeout(connect, RECONNECT_MS)
        }
      }
      source.addEventListener('reading', (event) => {
        const delta = parse<Delta>(event)
        if (delta) current.current.onReading?.(delta)
      })
      source.addEventListener('anomaly', (event) => {
        const anomaly = parse<AnomalyEvent>(event)
        if (anomaly) current.current.onAnomaly?.(anomaly)
      })
    }

    connect()
    return () => {
      stopped = true
      clearTimeout(retry)
      source?.close()
    }
  }, [])

  return connection
}

export const CONNECTION_TEXT: Record<Connection, string> = {
  connecting: 'Connecting to the live stream…',
  live: 'Live stream connected',
  reconnecting: 'Live stream lost; reconnecting…',
}
