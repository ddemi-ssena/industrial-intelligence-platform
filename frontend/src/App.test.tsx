import { render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import App from './App'

class IdleEventSource {
  static CLOSED = 2
  readyState = 0
  onopen = null
  onerror = null
  addEventListener() {}
  close() {}
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('App', () => {
  it('renders the platform title and the live status view', async () => {
    vi.stubGlobal('fetch', vi.fn(() => new Promise(() => {})))
    vi.stubGlobal('EventSource', IdleEventSource)
    render(<App />)
    expect(
      screen.getByRole('heading', { name: 'Industrial Intelligence Platform' }),
    ).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: /Machine status/ })).toBeInTheDocument()
  })
})
