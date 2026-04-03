import net from 'node:net'
import { EventEmitter } from 'node:events'

const DEFAULT_PORT = 9001
const DEFAULT_SERVER_VERSION = 520000
const DEFAULT_PRODUCT_ID = 1000000
const MAX_PAYLOAD_BYTES = 1024 * 1024
const MAX_LOG_ENTRIES = 120
const MAX_EVENT_ENTRIES = 200

export const MESSAGE_IDS = {
  GET_SERVER_INFORMATION: 6000,
  SERVER_INFORMATION: 6001,
  SERVER_INFORMATION_FAILED: 6002,
  HEARTBEAT: 6003,
  GET_DECODER_TIME: 6100,
  DECODER_TIME: 6101,
  DECODER_TIME_FAILED: 6102,
  TIME_EVENT: 6110,
  STOP_SESSION: 6400,
  EXIT_SESSION: 6401,
  START_SESSION: 6402,
  STARTMATIC_STATUS: 6403,
  SESSION_INFORMATION: 6404,
  RACE_TRACK_SETTINGS: 6405,
}

const SOCKET_STATES = {
  disconnected: 'disconnected',
  connecting: 'connecting',
  connected: 'connected',
}

function nowIso() {
  return new Date().toISOString()
}

function normalizePort(port) {
  const parsed = Number(port)
  if (!Number.isInteger(parsed) || parsed < 1 || parsed > 65535) {
    return DEFAULT_PORT
  }

  return parsed
}

function normalizeVersion(version) {
  const parsed = Number(version)
  if (!Number.isInteger(parsed) || parsed < 1) {
    return DEFAULT_SERVER_VERSION
  }

  return parsed
}

function normalizeProductId(productId) {
  const parsed = Number(productId)
  if (!Number.isInteger(parsed) || parsed < 1) {
    return DEFAULT_PRODUCT_ID
  }

  return parsed
}

function normalizePassword(password) {
  if (Array.isArray(password)) {
    return password.map((item) => String(item)).filter(Boolean)
  }

  if (typeof password === 'number') {
    return String(password)
      .split('')
      .filter(Boolean)
  }

  if (typeof password === 'string') {
    return password
      .trim()
      .split('')
      .filter(Boolean)
  }

  return []
}

function coerceMessageId(payload, fallbackId) {
  const payloadId = payload?.messageHeader?.messageID
  return Number.isInteger(payloadId) ? payloadId : fallbackId
}

function getTransponderKey(transponderId, transponderInstance) {
  return `${transponderId}:${transponderInstance ?? 1}`
}

function createRuntimeState() {
  return {
    serverInfo: null,
    decoderTime: null,
    recentEvents: [],
    transponders: new Map(),
    logEntries: [],
    totalMessagesIn: 0,
    totalMessagesOut: 0,
  }
}

export class LapSnapperClient extends EventEmitter {
  #socket = null

  #buffer = Buffer.alloc(0)

  #connection = {
    state: SOCKET_STATES.disconnected,
    host: '',
    port: DEFAULT_PORT,
    serverVersion: DEFAULT_SERVER_VERSION,
    productId: DEFAULT_PRODUCT_ID,
    password: '',
    connectedAt: null,
    disconnectedAt: null,
    disconnectReason: null,
    lastHeartbeatAt: null,
  }

  #runtime = createRuntimeState()

  async connect(options = {}) {
    const host = String(options.host ?? '').trim()
    if (!host) {
      throw new Error('Host is required to connect to LapSnapper')
    }

    const config = {
      host,
      port: normalizePort(options.port),
      serverVersion: normalizeVersion(options.serverVersion),
      productId: normalizeProductId(options.productId),
      password: String(options.password ?? ''),
    }

    await this.disconnect({ reason: 'Reconnecting with new settings' })
    this.#runtime = createRuntimeState()
    this.#buffer = Buffer.alloc(0)

    this.#connection = {
      ...this.#connection,
      ...config,
      state: SOCKET_STATES.connecting,
      connectedAt: null,
      disconnectedAt: null,
      disconnectReason: null,
      lastHeartbeatAt: null,
    }
    this.#emitStatus()

    return new Promise((resolve, reject) => {
      const socket = net.createConnection({
        host: config.host,
        port: config.port,
      })

      let settled = false

      const failConnection = (error) => {
        if (!settled) {
          settled = true
          this.#handleDisconnect(error.message)
          reject(error)
        }
      }

      socket.on('error', (error) => {
        this.#emitError(error)
        failConnection(error)
      })

      socket.on('close', () => {
        if (this.#socket === socket) {
          this.#handleDisconnect('Socket closed')
        }
      })

      socket.on('data', (chunk) => {
        try {
          this.#handleIncomingData(chunk)
        } catch (error) {
          this.#emitError(error)
          socket.destroy(error)
        }
      })

      socket.on('connect', () => {
        this.#socket = socket
        socket.setNoDelay(true)
        socket.setKeepAlive(true, 2_000)

        this.#connection.state = SOCKET_STATES.connected
        this.#connection.connectedAt = nowIso()
        this.#connection.disconnectReason = null
        this.#emitStatus()

        try {
          this.sendMessage(MESSAGE_IDS.GET_SERVER_INFORMATION, {
            password: normalizePassword(config.password),
          })
          this.requestDecoderTime()
        } catch (error) {
          socket.destroy(error)
          return
        }

        if (!settled) {
          settled = true
          resolve(this.getSnapshot())
        }
      })
    })
  }

  async disconnect({ reason = 'Disconnected by user' } = {}) {
    if (!this.#socket) {
      if (this.#connection.state !== SOCKET_STATES.disconnected) {
        this.#handleDisconnect(reason)
      }
      return this.getSnapshot()
    }

    const socket = this.#socket
    this.#socket = null

    socket.end()
    socket.destroy()

    this.#handleDisconnect(reason)
    return this.getSnapshot()
  }

  requestDecoderTime() {
    this.sendMessage(MESSAGE_IDS.GET_DECODER_TIME)
  }

  sendSessionInformation(payload) {
    this.sendMessage(MESSAGE_IDS.SESSION_INFORMATION, payload)
  }

  sendMessage(messageID, payload = {}) {
    if (!this.#socket || this.#connection.state !== SOCKET_STATES.connected) {
      throw new Error('Not connected to LapSnapper server')
    }

    const body = {
      messageHeader: {
        messageID,
        lapSnapperProductID: this.#connection.productId,
        serverVersion: this.#connection.serverVersion,
      },
      ...payload,
    }

    const payloadBuffer = Buffer.from(JSON.stringify(body), 'utf8')
    if (payloadBuffer.length > MAX_PAYLOAD_BYTES) {
      throw new Error('Payload too large for LapSnapper frame')
    }

    const frame = Buffer.alloc(6 + payloadBuffer.length)
    frame.writeUInt16LE(messageID, 0)
    frame.writeUInt32LE(payloadBuffer.length, 2)
    payloadBuffer.copy(frame, 6)

    this.#socket.write(frame)
    this.#runtime.totalMessagesOut += 1
    this.#pushLog({
      direction: 'out',
      messageID,
      payload: body,
      payloadLength: payloadBuffer.length,
    })
    this.#emitStatus()
  }

  getSnapshot() {
    const transponders = Array.from(this.#runtime.transponders.values())
    transponders.sort((a, b) => {
      if (a.bestLapTime == null && b.bestLapTime == null) {
        return b.lapCount - a.lapCount
      }
      if (a.bestLapTime == null) {
        return 1
      }
      if (b.bestLapTime == null) {
        return -1
      }
      return a.bestLapTime - b.bestLapTime
    })

    return {
      connection: { ...this.#connection },
      serverInfo: this.#runtime.serverInfo,
      decoderTime: this.#runtime.decoderTime,
      recentEvents: this.#runtime.recentEvents,
      transponders,
      logs: this.#runtime.logEntries,
      counters: {
        totalMessagesIn: this.#runtime.totalMessagesIn,
        totalMessagesOut: this.#runtime.totalMessagesOut,
      },
    }
  }

  #handleIncomingData(chunk) {
    this.#buffer = Buffer.concat([this.#buffer, chunk])

    while (this.#buffer.length >= 6) {
      const frameMessageID = this.#buffer.readUInt16LE(0)
      let payloadLength = this.#buffer.readUInt32LE(2)

      if (payloadLength > MAX_PAYLOAD_BYTES) {
        const interpretedLength = payloadLength - 6
        if (interpretedLength > 0 && interpretedLength <= MAX_PAYLOAD_BYTES) {
          payloadLength = interpretedLength
        } else {
          throw new Error(`Invalid payload length: ${payloadLength}`)
        }
      }

      const frameLength = 6 + payloadLength
      if (this.#buffer.length < frameLength) {
        return
      }

      const payloadBuffer = this.#buffer.subarray(6, frameLength)
      this.#buffer = this.#buffer.subarray(frameLength)

      let payload
      try {
        payload = JSON.parse(payloadBuffer.toString('utf8'))
      } catch {
        this.#pushLog({
          direction: 'in',
          messageID: frameMessageID,
          payload: {
            parsingError: 'Failed to decode JSON payload',
          },
          payloadLength,
        })
        continue
      }

      const messageID = coerceMessageId(payload, frameMessageID)
      this.#runtime.totalMessagesIn += 1
      this.#pushLog({
        direction: 'in',
        messageID,
        payload,
        payloadLength,
      })

      this.#handleMessage(messageID, payload)
    }
  }

  #handleMessage(messageID, payload) {
    const receivedAt = nowIso()

    switch (messageID) {
      case MESSAGE_IDS.SERVER_INFORMATION: {
        this.#runtime.serverInfo = {
          receivedAt,
          ...payload,
        }
        break
      }
      case MESSAGE_IDS.SERVER_INFORMATION_FAILED: {
        this.#emitError(
          new Error(
            'LapSnapper server rejected the handshake (version mismatch or unsupported server type)',
          ),
        )
        break
      }
      case MESSAGE_IDS.HEARTBEAT: {
        this.#connection.lastHeartbeatAt = receivedAt
        break
      }
      case MESSAGE_IDS.DECODER_TIME: {
        this.#runtime.decoderTime = {
          value: payload.decoderTime,
          receivedAt,
        }
        break
      }
      case MESSAGE_IDS.DECODER_TIME_FAILED: {
        this.#emitError(new Error('Decoder time is not currently available'))
        break
      }
      case MESSAGE_IDS.TIME_EVENT: {
        this.#handleTimeEvent(payload, receivedAt)
        break
      }
      default:
        break
    }

    this.#emitStatus()
  }

  #handleTimeEvent(payload, receivedAt) {
    const absolute = payload.absoluteTime ?? {}
    const transponderID = Number(payload.transponderID)
    const transponderInstance = Number(payload.transponderInstance ?? 1)
    const absoluteTime = Number(absolute.absoluteTime)
    const lapLine = Number(payload.lapLine ?? 1)

    const event = {
      receivedAt,
      transponderID,
      transponderInstance,
      transponderName: payload.transponderName ?? '',
      timeStampID: Number(absolute.timeStampID ?? 0),
      absoluteTime,
      lapLine,
      isLapLine: lapLine === 1,
    }

    this.#runtime.recentEvents = [event, ...this.#runtime.recentEvents].slice(
      0,
      MAX_EVENT_ENTRIES,
    )

    const key = getTransponderKey(transponderID, transponderInstance)
    const existing = this.#runtime.transponders.get(key) ?? {
      key,
      transponderID,
      transponderInstance,
      transponderName: payload.transponderName ?? '',
      lapCount: 0,
      bestLapTime: null,
      lastLapTime: null,
      lastAbsoluteTime: null,
      lastLapAbsoluteTime: null,
      firstSeenAt: receivedAt,
      lastSeenAt: receivedAt,
    }

    existing.transponderName = payload.transponderName || existing.transponderName
    existing.lastSeenAt = receivedAt
    existing.lastAbsoluteTime = Number.isFinite(absoluteTime)
      ? absoluteTime
      : existing.lastAbsoluteTime

    if (event.isLapLine && Number.isFinite(absoluteTime)) {
      if (
        Number.isFinite(existing.lastLapAbsoluteTime) &&
        absoluteTime >= existing.lastLapAbsoluteTime
      ) {
        const lapTime = absoluteTime - existing.lastLapAbsoluteTime
        existing.lastLapTime = lapTime
        existing.bestLapTime =
          existing.bestLapTime == null
            ? lapTime
            : Math.min(existing.bestLapTime, lapTime)
      }

      existing.lastLapAbsoluteTime = absoluteTime
      existing.lapCount += 1
    }

    this.#runtime.transponders.set(key, existing)
    this.emit('timeEvent', event)
  }

  #pushLog(entry) {
    const item = {
      timestamp: nowIso(),
      ...entry,
    }

    this.#runtime.logEntries = [item, ...this.#runtime.logEntries].slice(
      0,
      MAX_LOG_ENTRIES,
    )
    this.emit('log', item)
  }

  #emitStatus() {
    this.emit('status', this.getSnapshot())
  }

  #emitError(error) {
    this.emit('error', {
      message: error.message,
      timestamp: nowIso(),
    })
  }

  #handleDisconnect(reason) {
    this.#connection.state = SOCKET_STATES.disconnected
    this.#connection.disconnectedAt = nowIso()
    this.#connection.disconnectReason = reason
    this.#connection.lastHeartbeatAt = null
    this.#socket = null
    this.#buffer = Buffer.alloc(0)
    this.#emitStatus()
  }
}

export function createLapSnapperClient() {
  return new LapSnapperClient()
}
