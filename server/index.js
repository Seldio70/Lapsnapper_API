import http from 'node:http'
import express from 'express'
import { WebSocket, WebSocketServer } from 'ws'
import { createLapSnapperClient } from './lapsnapperClient.js'

const BRIDGE_PORT = Number(process.env.BRIDGE_PORT ?? 8787)

const app = express()
app.disable('x-powered-by')
app.use(express.json({ limit: '1mb' }))

const lapSnapper = createLapSnapperClient()
const server = http.createServer(app)
const wsServer = new WebSocketServer({ noServer: true })
const clients = new Set()

function broadcast(packet) {
  const data = JSON.stringify(packet)
  for (const client of clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(data)
    }
  }
}

lapSnapper.on('status', (snapshot) => {
  broadcast({ type: 'status', data: snapshot })
})

lapSnapper.on('log', (entry) => {
  broadcast({ type: 'log', data: entry })
})

lapSnapper.on('timeEvent', (event) => {
  broadcast({ type: 'timeEvent', data: event })
})

lapSnapper.on('error', (error) => {
  broadcast({ type: 'error', data: error })
})

app.get('/api/health', (_req, res) => {
  res.json({
    ok: true,
    bridgePort: BRIDGE_PORT,
    connection: lapSnapper.getSnapshot().connection,
  })
})

app.get('/api/session', (_req, res) => {
  res.json(lapSnapper.getSnapshot())
})

app.post('/api/connect', async (req, res) => {
  try {
    const {
      host,
      port = 9001,
      password = '',
      productId = 1000000,
      serverVersion = 520000,
    } = req.body ?? {}

    if (!host || typeof host !== 'string') {
      return res.status(400).json({ error: 'Host is required' })
    }

    const snapshot = await lapSnapper.connect({
      host,
      port,
      password,
      productId,
      serverVersion,
    })

    return res.json(snapshot)
  } catch (error) {
    return res.status(500).json({
      error: error.message,
    })
  }
})

app.post('/api/disconnect', async (_req, res) => {
  const snapshot = await lapSnapper.disconnect({ reason: 'Disconnected by API request' })
  res.json(snapshot)
})

app.post('/api/request-decoder-time', (req, res) => {
  try {
    lapSnapper.requestDecoderTime()
    res.json({ ok: true })
  } catch (error) {
    res.status(409).json({
      ok: false,
      error: error.message,
    })
  }
})

app.post('/api/send-session-information', (req, res) => {
  try {
    lapSnapper.sendSessionInformation(req.body ?? {})
    res.json({ ok: true })
  } catch (error) {
    res.status(409).json({
      ok: false,
      error: error.message,
    })
  }
})

server.on('upgrade', (request, socket, head) => {
  let pathname = '/'
  try {
    const parsed = new URL(request.url ?? '/', 'http://localhost')
    pathname = parsed.pathname
  } catch {
    socket.destroy()
    return
  }

  if (pathname !== '/ws') {
    socket.destroy()
    return
  }

  wsServer.handleUpgrade(request, socket, head, (ws) => {
    wsServer.emit('connection', ws, request)
  })
})

wsServer.on('connection', (ws) => {
  clients.add(ws)
  ws.send(JSON.stringify({ type: 'status', data: lapSnapper.getSnapshot() }))

  ws.on('close', () => {
    clients.delete(ws)
  })
})

server.listen(BRIDGE_PORT, () => {
  console.log(`LapSnapper bridge listening on http://localhost:${BRIDGE_PORT}`)
})

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, async () => {
    await lapSnapper.disconnect({ reason: `${signal} received` })
    wsServer.close()
    server.close(() => {
      process.exit(0)
    })
  })
}
