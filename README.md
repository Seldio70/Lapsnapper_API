# LapSnapper Live Web App

This project is a React + Node bridge for the **LapSnapper Socket Server v5.20**.

It focuses on the 3 core goals:

1. Connect to the LapSnapper tablet/socket server (`host:9001`) using the v5.20 handshake.
2. Retrieve session-related snapshot data (server info, decoder time, system state, transponder stats).
3. Stream live timing events on the fly (message `6110`) to the web UI.

## Protocol Notes Implemented

- Raw TCP socket, not HTTP/WebSocket.
- Binary frame:
  - `2 bytes` message ID (Little Endian)
  - `4 bytes` payload length
  - `n bytes` JSON payload
- Initial handshake message: `6000` (Get Server Information)
- Main inbound messages handled:
  - `6001` Server Information
  - `6003` Heartbeat
  - `6101` Decoder Time
  - `6110` Time Event

## Project Structure

- `server/index.js` - Bridge API + WebSocket broadcaster
- `server/lapsnapperClient.js` - TCP client, frame parsing, protocol handling
- `src/App.jsx` - Web dashboard UI

## Run

```bash
npm install
npm run dev:all
```

This starts:

- React app (Vite): `http://localhost:5173`
- Node bridge API/WebSocket: `http://localhost:8787`

## How To Use

1. Open `http://localhost:5173`
2. Enter your tablet IP (or LapSnapper host), port (`9001`), password, product ID, and server version (`520000`).
3. Click **Connect**.
4. Watch:
   - **Session Data** panel (server + decoder + transponder stats)
   - **Live Data Stream** panel (incoming lap events)
   - **Bridge Log** panel (raw protocol messages in/out)

## API Endpoints

- `POST /api/connect`
- `POST /api/disconnect`
- `GET /api/session`
- `POST /api/request-decoder-time`

## Important

The browser cannot open raw TCP sockets directly, so the Node bridge is required. The web UI talks to the bridge via HTTP and WebSocket.
