// The dashboard shell: title, main navigation, the replay note and the routes.
import { Link, NavLink, Route, Routes } from 'react-router'
import AnalyticsPage from './AnalyticsPage'
import AnomaliesPage from './AnomaliesPage'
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
            <li>
              <NavLink to="/anomalies">Anomalies</NavLink>
            </li>
            <li>
              <NavLink to="/analytics">Analytics</NavLink>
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
          <Route path="/anomalies" element={<AnomaliesPage />} />
          <Route path="/analytics" element={<AnalyticsPage />} />
          <Route path="*" element={<NotFound />} />
        </Routes>
      </main>
    </>
  )
}

export default App
