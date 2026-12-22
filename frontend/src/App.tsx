// Thin vertical slice (feature 10): one live status view. The real pages (Overview, Machine
// Monitoring, Anomalies, Analytics) arrive in M5.
import LiveStatus from './LiveStatus'

function App() {
  return (
    <main>
      <h1>Industrial Intelligence Platform</h1>
      <LiveStatus />
    </main>
  )
}

export default App
