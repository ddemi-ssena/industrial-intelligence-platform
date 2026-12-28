// The dashboard shell: title, main navigation, the replay note and the routes. Features 24-25
// add /anomalies and /analytics, and their links in the navigation.
import { Link, NavLink, Route, Routes } from 'react-router'
import { MACHINE_ID } from './liveApi'
import { MachineRoute } from './MachineMonitoring'
import Overview from './Overview'

function NotFound() {
  return (
    <section aria-labelledby="not-found-title">
      <h2 id="not-found-title">Page not found</h2>
      <p>
        <Link to="/">Back to the Overview</Link>
      </p>
    </section>
  )
}

function App() {
  return (
    <>
      <header className="shell-header">
        <h1>Industrial Intelligence Platform</h1>
        <nav aria-label="Main">
          <ul>
            <li>
              <NavLink to="/" end>
                Overview
              </NavLink>
            </li>
            <li>
              <NavLink to={`/machines/${MACHINE_ID}`}>Machine</NavLink>
            </li>
          </ul>
        </nav>
      </header>
      <main>
        <p className="note">
          Replay of the MetroPT-3 dataset (one metro train air compressor), not a live plant feed.
        </p>
        <Routes>
          <Route path="/" element={<Overview />} />
          <Route path="/machines/:machineId" element={<MachineRoute />} />
          <Route path="*" element={<NotFound />} />
        </Routes>
      </main>
    </>
  )
}

export default App
