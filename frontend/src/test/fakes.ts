// Test doubles shared by the component tests: a controllable EventSource and a fetch stub that
// answers by URL.
import { vi } from 'vitest'

export class FakeEventSource {
  static CONNECTING = 0
  static OPEN = 1
  static CLOSED = 2
  static instances: FakeEventSource[] = []
  readyState = FakeEventSource.CONNECTING
  onopen: (() => void) | null = null
  onerror: (() => void) | null = null
  listeners = new Map<string, (event: MessageEvent<string>) => void>()
  closed = false

  url: string

  constructor(url: string) {
    this.url = url
    FakeEventSource.instances.push(this)
  }

  addEventListener(type: string, listener: (event: MessageEvent<string>) => void) {
    this.listeners.set(type, listener)
  }

  close() {
    this.closed = true
    this.readyState = FakeEventSource.CLOSED
  }

  open() {
    this.readyState = FakeEventSource.OPEN
    this.onopen?.()
  }

  fail(readyState = FakeEventSource.CONNECTING) {
    this.readyState = readyState
    this.onerror?.()
  }

  emit(type: string, data: unknown) {
    const text = typeof data === 'string' ? data : JSON.stringify(data)
    this.listeners.get(type)?.(new MessageEvent(type, { data: text }))
  }

  static latest(): FakeEventSource {
    return FakeEventSource.instances[FakeEventSource.instances.length - 1]
  }
}

export function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

type Answer = Response | Promise<Response> | (() => Response | Promise<Response>)

/**
 * Stubs `fetch` and `EventSource`. Each request is answered by the route whose key is its path
 * (the URL without the query); a URL with no route never settles (a section that stays loading).
 */
export function stubApi(routes: Record<string, Answer>) {
  FakeEventSource.instances = []
  const fetchMock = vi.fn((url: string) => {
    const answer = routes[url.split('?')[0]]
    if (answer === undefined) return new Promise<Response>(() => {})
    const result = typeof answer === 'function' ? answer() : answer
    return Promise.resolve(result).then((r) => r.clone())
  })
  vi.stubGlobal('fetch', fetchMock)
  vi.stubGlobal('EventSource', FakeEventSource)
  return fetchMock
}
