import { render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import App from './App'

class IdleEventSource {
  static CLOSED = 2
  readyState = 0
  onopen = null
  onerror = null
  addEventListener() {}
  close() {}
}

function renderAt(path: string) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )
}

beforeEach(() => {
  vi.stubGlobal('fetch', vi.fn(() => new Promise(() => {})))
  vi.stubGlobal('EventSource', IdleEventSource)
})

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('App', () => {
  it('renders the shell with the Overview marked current at /', () => {
    renderAt('/')
    expect(
      screen.getByRole('heading', { level: 1, name: 'Industrial Intelligence Platform' }),
    ).toBeInTheDocument()
    const nav = screen.getByRole('navigation', { name: 'Main' })
    expect(within(nav).getByRole('link', { name: 'Overview' })).toHaveAttribute(
      'aria-current',
      'page',
    )
    expect(screen.getByText(/Replay of the MetroPT-3 dataset/)).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: /Machine status/ })).toBeInTheDocument()
  })

  it('shows Page not found at an unknown path, with a link back', () => {
    renderAt('/nowhere')
    expect(screen.getByRole('heading', { name: 'Page not found' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Back to the Overview' })).toHaveAttribute('href', '/')
    expect(
      within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', {
        name: 'Overview',
      }),
    ).not.toHaveAttribute('aria-current')
  })

  it('links the Machine page in the navigation and marks it current there', () => {
    renderAt('/machines/METROPT_COMPRESSOR_01')
    const link = within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', {
      name: 'Machine',
    })
    expect(link).toHaveAttribute('href', '/machines/METROPT_COMPRESSOR_01')
    expect(link).toHaveAttribute('aria-current', 'page')
    expect(screen.getByText('Loading the machine…')).toBeInTheDocument()
  })

  it('links the Analytics page in the navigation and marks it current there', () => {
    renderAt('/analytics')
    const link = within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', {
      name: 'Analytics',
    })
    expect(link).toHaveAttribute('href', '/analytics')
    expect(link).toHaveAttribute('aria-current', 'page')
    expect(screen.getByText('Loading daily metrics…')).toBeInTheDocument()
  })

  it('links the Anomalies page in the navigation and marks it current there', () => {
    renderAt('/anomalies')
    const link = within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', {
      name: 'Anomalies',
    })
    expect(link).toHaveAttribute('href', '/anomalies')
    expect(link).toHaveAttribute('aria-current', 'page')
    expect(screen.getByText('Loading anomalies…')).toBeInTheDocument()
  })
})
