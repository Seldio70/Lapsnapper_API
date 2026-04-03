import { useCallback, useEffect, useMemo, useState } from 'react'
import './App.css'

const DEFAULT_CONFIG = {
  host: '',
  port: '9001',
  password: '1234',
  productId: '1000000',
  serverVersion: '520000',
}

const CONFIG_STORAGE_KEY = 'lapsnapper.bridge.config.v1'

async function apiRequest(path, options = {}) {
  const response = await fetch(path, {
    method: options.method ?? 'GET',
    headers: {
      'Content-Type': 'application/json',
    },
    body: options.body ? JSON.stringify(options.body) : undefined,
  })

  const payload = await response.json().catch(() => ({}))
  if (!response.ok) {
    const message = payload?.error ?? `Request failed: ${response.status}`
    throw new Error(message)
  }

  return payload
}

function formatMs(value) {
  if (!Number.isFinite(Number(value))) {
    return '-'
  }

  const ms = Math.max(0, Math.round(Number(value)))
  const minutes = Math.floor(ms / 60000)
  const seconds = Math.floor((ms % 60000) / 1000)
  const milliseconds = ms % 1000

  return `${minutes}:${String(seconds).padStart(2, '0')}.${String(milliseconds).padStart(3, '0')}`
}

function formatServerVersion(value) {
  if (!Number.isFinite(Number(value))) {
    return '-'
  }

  const version = Number(value)
  const major = Math.floor(version / 100000)
  const minor = Math.floor((version % 100000) / 1000)
  const patch = version % 1000

  return `${major}.${String(minor).padStart(2, '0')}.${String(patch).padStart(3, '0')}`
}

function formatTimestamp(iso) {
  if (!iso) {
    return '-'
  }

  const date = new Date(iso)
  if (Number.isNaN(date.getTime())) {
    return '-'
  }

  return date.toLocaleTimeString()
}

function toNumber(value, fallback) {
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : fallback
}

function loadStoredConfig() {
  try {
    const raw = localStorage.getItem(CONFIG_STORAGE_KEY)
    if (!raw) {
      return DEFAULT_CONFIG
    }

    const parsed = JSON.parse(raw)
    return {
      ...DEFAULT_CONFIG,
      ...parsed,
    }
  } catch {
    return DEFAULT_CONFIG
  }
}

function compactJson(value, maxLength = 160) {
  const text = JSON.stringify(value)
  if (text.length <= maxLength) {
    return text
  }

  return `${text.slice(0, maxLength)}...`
}

function App() {
  const [config, setConfig] = useState(() => loadStoredConfig())
  const [snapshot, setSnapshot] = useState(null)
  const [bridgeState, setBridgeState] = useState('connecting')
  const [busyAction, setBusyAction] = useState('')
  const [errorMessage, setErrorMessage] = useState('')
  const [logFeed, setLogFeed] = useState([])
  const [now, setNow] = useState(Date.now())

  const refreshSnapshot = useCallback(async () => {
    const data = await apiRequest('/api/session')
    setSnapshot(data)
    setErrorMessage('')
    return data
  }, [])

  useEffect(() => {
    const intervalId = window.setInterval(() => {
      setNow(Date.now())
    }, 1000)

    return () => {
      window.clearInterval(intervalId)
    }
  }, [])

  useEffect(() => {
    refreshSnapshot().catch((error) => {
      setErrorMessage(error.message)
      setBridgeState('offline')
    })

    let reconnectTimer = null
    let socket = null
    let shouldReconnect = true

    const connectSocket = () => {
      const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
      socket = new WebSocket(`${protocol}://${window.location.host}/ws`)

      socket.onopen = () => {
        setBridgeState('online')
      }

      socket.onmessage = (event) => {
        let packet
        try {
          packet = JSON.parse(event.data)
        } catch {
          return
        }

        if (packet.type === 'status') {
          setSnapshot(packet.data)
          return
        }

        if (packet.type === 'log') {
          setLogFeed((current) => [packet.data, ...current].slice(0, 40))
          return
        }

        if (packet.type === 'error') {
          setErrorMessage(packet.data?.message ?? 'Unknown bridge error')
        }
      }

      socket.onclose = () => {
        setBridgeState('offline')
        if (shouldReconnect) {
          reconnectTimer = window.setTimeout(connectSocket, 1500)
        }
      }

      socket.onerror = () => {
        setBridgeState('offline')
      }
    }

    connectSocket()

    return () => {
      shouldReconnect = false
      if (reconnectTimer) {
        window.clearTimeout(reconnectTimer)
      }
      if (socket && socket.readyState <= WebSocket.OPEN) {
        socket.close()
      }
    }
  }, [refreshSnapshot])

  const runAction = useCallback(async (name, action) => {
    setBusyAction(name)
    try {
      await action()
    } finally {
      setBusyAction('')
    }
  }, [])

  const onFieldChange = (field) => (event) => {
    const value = event.target.value
    setConfig((current) => ({
      ...current,
      [field]: value,
    }))
  }

  const onConnect = async () => {
    await runAction('connect', async () => {
      const payload = {
        host: config.host,
        port: toNumber(config.port, 9001),
        password: config.password,
        productId: toNumber(config.productId, 1000000),
        serverVersion: toNumber(config.serverVersion, 520000),
      }

      const data = await apiRequest('/api/connect', {
        method: 'POST',
        body: payload,
      })

      localStorage.setItem(CONFIG_STORAGE_KEY, JSON.stringify(config))
      setSnapshot(data)
      setErrorMessage('')
    }).catch((error) => {
      setErrorMessage(error.message)
    })
  }

  const onDisconnect = async () => {
    await runAction('disconnect', async () => {
      const data = await apiRequest('/api/disconnect', {
        method: 'POST',
      })
      setSnapshot(data)
      setErrorMessage('')
    }).catch((error) => {
      setErrorMessage(error.message)
    })
  }

  const onRequestDecoderTime = async () => {
    await runAction('decoder-time', async () => {
      await apiRequest('/api/request-decoder-time', {
        method: 'POST',
      })
      setErrorMessage('')
    }).catch((error) => {
      setErrorMessage(error.message)
    })
  }

  const connection = snapshot?.connection
  const serverInfo = snapshot?.serverInfo
  const decoderInfo = serverInfo?.decoderInfo
  const isConnected = connection?.state === 'connected'

  const heartbeatAge = useMemo(() => {
    const lastHeartbeatAt = connection?.lastHeartbeatAt
    if (!lastHeartbeatAt) {
      return '-'
    }

    const deltaSeconds = Math.max(
      0,
      Math.floor((now - new Date(lastHeartbeatAt).getTime()) / 1000),
    )
    return `${deltaSeconds}s ago`
  }, [connection?.lastHeartbeatAt, now])

  const transponders = snapshot?.transponders ?? []
  const recentEvents = snapshot?.recentEvents ?? []
  const logs = logFeed.length > 0 ? logFeed : snapshot?.logs ?? []

  return (
    <main className="app-shell">
      <header className="hero">
        <p className="hero-kicker">LapSnapper v5.20 Bridge</p>
        <h1>Live Kart Timing Dashboard</h1>
        <p className="hero-copy">
          Connect to your tablet socket server, fetch session data, and stream lap events in real time.
        </p>
      </header>

      <section className="panel">
        <div className="panel-title-row">
          <h2>1) Connection Setup</h2>
          <span className={`badge badge-${bridgeState}`}>Bridge: {bridgeState}</span>
        </div>

        <div className="form-grid">
          <label>
            Tablet IP / Host
            <input
              type="text"
              value={config.host}
              onChange={onFieldChange('host')}
              placeholder="192.168.1.150"
            />
          </label>

          <label>
            Port
            <input type="number" value={config.port} onChange={onFieldChange('port')} />
          </label>

          <label>
            Password
            <input type="text" value={config.password} onChange={onFieldChange('password')} />
          </label>

          <label>
            Product ID
            <input
              type="number"
              value={config.productId}
              onChange={onFieldChange('productId')}
            />
          </label>

          <label>
            Server Version
            <input
              type="number"
              value={config.serverVersion}
              onChange={onFieldChange('serverVersion')}
            />
          </label>
        </div>

        <div className="actions">
          <button onClick={onConnect} disabled={busyAction !== '' || !config.host.trim()}>
            {busyAction === 'connect' ? 'Connecting...' : 'Connect'}
          </button>
          <button
            className="secondary"
            onClick={onDisconnect}
            disabled={busyAction !== '' || !isConnected}
          >
            {busyAction === 'disconnect' ? 'Disconnecting...' : 'Disconnect'}
          </button>
          <button
            className="secondary"
            onClick={onRequestDecoderTime}
            disabled={busyAction !== '' || !isConnected}
          >
            {busyAction === 'decoder-time' ? 'Requesting...' : 'Request Decoder Time'}
          </button>
          <button className="ghost" onClick={() => refreshSnapshot().catch(() => {})}>
            Refresh Snapshot
          </button>
        </div>

        <div className="status-grid">
          <div>
            <p className="label">Socket State</p>
            <p className="value">{connection?.state ?? 'disconnected'}</p>
          </div>
          <div>
            <p className="label">Connected At</p>
            <p className="value">{formatTimestamp(connection?.connectedAt)}</p>
          </div>
          <div>
            <p className="label">Heartbeat</p>
            <p className="value">{heartbeatAge}</p>
          </div>
          <div>
            <p className="label">Reason</p>
            <p className="value">{connection?.disconnectReason ?? '-'}</p>
          </div>
        </div>

        {errorMessage ? <p className="error">{errorMessage}</p> : null}
      </section>

      <section className="panel">
        <div className="panel-title-row">
          <h2>2) Session Data</h2>
          <span className="muted">Top drivers by best lap</span>
        </div>

        <div className="status-grid">
          <div>
            <p className="label">Server Version</p>
            <p className="value">{formatServerVersion(serverInfo?.messageHeader?.serverVersion)}</p>
          </div>
          <div>
            <p className="label">System State</p>
            <p className="value">{serverInfo?.systemState ?? '-'}</p>
          </div>
          <div>
            <p className="label">Decoder ID</p>
            <p className="value">{decoderInfo?.deviceID ?? '-'}</p>
          </div>
          <div>
            <p className="label">Decoder Time</p>
            <p className="value">{formatMs(snapshot?.decoderTime?.value)}</p>
          </div>
        </div>

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Transponder</th>
                <th>Name</th>
                <th>Laps</th>
                <th>Best Lap</th>
                <th>Last Lap</th>
                <th>Last Seen</th>
              </tr>
            </thead>
            <tbody>
              {transponders.length === 0 ? (
                <tr>
                  <td colSpan={6} className="empty">
                    Waiting for lap events...
                  </td>
                </tr>
              ) : (
                transponders.map((item) => (
                  <tr key={item.key}>
                    <td>
                      {item.transponderID}/{item.transponderInstance}
                    </td>
                    <td>{item.transponderName || '-'}</td>
                    <td>{item.lapCount}</td>
                    <td>{formatMs(item.bestLapTime)}</td>
                    <td>{formatMs(item.lastLapTime)}</td>
                    <td>{formatTimestamp(item.lastSeenAt)}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>

      <section className="panel">
        <div className="panel-title-row">
          <h2>3) Live Data Stream</h2>
          <span className="muted">Message ID 6110</span>
        </div>

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Received</th>
                <th>Transponder</th>
                <th>Name</th>
                <th>Absolute Time</th>
                <th>Line</th>
                <th>Stamp</th>
              </tr>
            </thead>
            <tbody>
              {recentEvents.length === 0 ? (
                <tr>
                  <td colSpan={6} className="empty">
                    Live feed will appear here after the first pass.
                  </td>
                </tr>
              ) : (
                recentEvents.slice(0, 30).map((event, index) => (
                  <tr key={`${event.timeStampID}-${event.transponderID}-${index}`}>
                    <td>{formatTimestamp(event.receivedAt)}</td>
                    <td>
                      {event.transponderID}/{event.transponderInstance}
                    </td>
                    <td>{event.transponderName || '-'}</td>
                    <td>{formatMs(event.absoluteTime)}</td>
                    <td>{event.isLapLine ? 'Lap' : 'Sector'}</td>
                    <td>{event.timeStampID}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>

      <section className="panel">
        <div className="panel-title-row">
          <h2>Bridge Log</h2>
          <span className="muted">Inbound + outbound socket packets</span>
        </div>

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Time</th>
                <th>Direction</th>
                <th>Message ID</th>
                <th>Payload</th>
              </tr>
            </thead>
            <tbody>
              {logs.length === 0 ? (
                <tr>
                  <td colSpan={4} className="empty">
                    No packets yet.
                  </td>
                </tr>
              ) : (
                logs.slice(0, 25).map((entry, index) => (
                  <tr key={`${entry.timestamp}-${entry.messageID}-${index}`}>
                    <td>{formatTimestamp(entry.timestamp)}</td>
                    <td className={`dir-${entry.direction}`}>{entry.direction}</td>
                    <td>{entry.messageID}</td>
                    <td className="mono">{compactJson(entry.payload)}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>
    </main>
  )
}

export default App
