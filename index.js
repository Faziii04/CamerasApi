import express from 'express';
import { WebSocketServer } from 'ws';
import { createServer } from 'http';
import cors from 'cors';

const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ server, path: '/stream' });

app.use(cors({
  origin: process.env.FRONTEND_URL || '*',
  methods: ['GET'],
}));

const HTTP_PORT = process.env.PORT || 3000;

const cameras = {};     // cameraId -> { ws, latestFrame, timestamp, connected }
const sseClients = {};  // cameraId -> Set of res objects

function fanOutEvent(cameraId, payload) {
  const clients = sseClients[cameraId];
  if (!clients?.size) return;
  const line = `data: ${JSON.stringify(payload)}\n\n`;
  for (const res of clients) res.write(line);
}

// ── WebSocket server ─────────────────────────────────────────────────────────
wss.on('connection', (ws, req) => {
  let cameraId = null;
  const clientIP = req.socket.remoteAddress;

  console.log(`🔌 New WebSocket connection from ${clientIP}`);

  ws.on('message', (data) => {
    console.log(`📨 Received data from ${clientIP}: ${Buffer.isBuffer(data) ? 'BINARY' : 'TEXT'} (${data.length} bytes)`);

    // Try to parse as JSON (registration or event message)
    let jsonMessage = null;
    try {
      const text = Buffer.isBuffer(data) ? data.toString('utf8') : data;
      jsonMessage = JSON.parse(text);
    } catch (_) {}

    // Handle registration
    if (jsonMessage?.type === 'register' && jsonMessage.cameraId) {
      cameraId = jsonMessage.cameraId;
      cameras[cameraId] = {
        ws,
        latestFrame: null,
        timestamp: Date.now(),
        connected: true,
      };
      console.log(`✅ Camera registered: ${cameraId} from ${clientIP}`);
      return;
    }

    // Handle event from ESP32 — fan out to SSE clients
    if (jsonMessage?.type === 'event' && cameraId) {
      console.log(`📣 Event from ${cameraId}:`, jsonMessage);
      fanOutEvent(cameraId, jsonMessage);
      return;
    }

    // Handle binary JPEG frame
    if (Buffer.isBuffer(data)) {
      const isJpeg = data[0] === 0xff && data[1] === 0xd8 && data[2] === 0xff;
      console.log(`   → Binary data - JPEG: ${isJpeg ? 'YES' : 'NO'}`);

      if (!cameraId && isJpeg) {
        cameraId = `cam_${clientIP.split(':').pop()}`;
        cameras[cameraId] = {
          ws,
          latestFrame: data,
          timestamp: Date.now(),
          connected: true,
        };
        console.log(`✅ Auto-registered camera: ${cameraId}`);
      } else if (cameraId && cameras[cameraId] && isJpeg) {
        cameras[cameraId].latestFrame = data;
        cameras[cameraId].timestamp = Date.now();
        console.log(`✅ Frame stored for ${cameraId}: ${data.length} bytes`);
      }
    }
  });

  ws.on('close', () => {
    if (cameraId && cameras[cameraId]) {
      cameras[cameraId].connected = false;
      console.log(`🔌 Camera disconnected: ${cameraId}`);
    } else {
      console.log(`🔌 Client disconnected: ${clientIP}`);
    }
  });

  ws.on('error', (err) => {
    console.error(`❌ WebSocket error from ${clientIP}: ${err.message}`);
  });
});

// ── SSE endpoint for browser clients ────────────────────────────────────────
app.get('/api/events/:cameraId', (req, res) => {
  const { cameraId } = req.params;

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();

  if (!sseClients[cameraId]) sseClients[cameraId] = new Set();
  sseClients[cameraId].add(res);
  console.log(`📡 SSE client connected for ${cameraId} (total: ${sseClients[cameraId].size})`);

  // Send an initial connection confirmation event
  res.write(`data: ${JSON.stringify({ type: 'connected', cameraId })}\n\n`);

  // Keep-alive ping every 20s — prevents proxies (Render, nginx) from dropping idle connections
  const ping = setInterval(() => res.write(': ping\n\n'), 20_000);

  req.on('close', () => {
    clearInterval(ping);
    sseClients[cameraId]?.delete(res);
    console.log(`📡 SSE client disconnected from ${cameraId} (remaining: ${sseClients[cameraId]?.size ?? 0})`);
  });
});

// ── REST endpoints ───────────────────────────────────────────────────────────

// List all cameras
app.get('/api/cameras', (req, res) => {
  const cameraList = Object.keys(cameras).map(id => ({
    id,
    connected: cameras[id].connected,
    hasFrame: !!cameras[id].latestFrame,
    frameSize: cameras[id].latestFrame?.length || 0,
    lastUpdate: cameras[id].timestamp,
    sseListeners: sseClients[id]?.size ?? 0,
  }));
  res.json({ cameras: cameraList });
});

// Get latest JPEG frame from a camera
app.get('/api/frame/:cameraId', (req, res) => {
  const { cameraId } = req.params;
  const camera = cameras[cameraId];

  if (!camera) {
    return res.status(404).json({ error: `Camera ${cameraId} not found` });
  }
  if (!camera.latestFrame) {
    return res.status(404).json({ error: `No frame available from ${cameraId}` });
  }

  res.setHeader('Content-Type', 'image/jpeg');
  res.setHeader('X-Timestamp', camera.timestamp);
  res.send(camera.latestFrame);
});

// MJPEG stream from a camera
app.get('/api/stream/:cameraId', (req, res) => {
  const { cameraId } = req.params;
  const camera = cameras[cameraId];

  if (!camera) {
    return res.status(404).json({ error: `Camera ${cameraId} not found` });
  }

  res.setHeader('Content-Type', 'multipart/x-mixed-replace; boundary=frame');
  res.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate');
  res.setHeader('Pragma', 'no-cache');
  res.setHeader('Expires', '0');
  res.setHeader('X-Accel-Buffering', 'no');
  res.setHeader('Connection', 'keep-alive');

  const frameInterval = setInterval(() => {
    if (camera.latestFrame) {
      res.write('--frame\r\n');
      res.write('Content-Type: image/jpeg\r\n');
      res.write(`Content-Length: ${camera.latestFrame.length}\r\n`);
      res.write(`X-Timestamp: ${camera.timestamp}\r\n\r\n`);
      res.write(camera.latestFrame);
      res.write('\r\n');
    }
  }, 2); // ~20fps

  req.on('close', () => {
    clearInterval(frameInterval);
    console.log(`📡 Stream client disconnected from ${cameraId}`);
  });
});

// Health check
app.get('/api/health', (req, res) => {
  res.json({
    status: 'ok',
    timestamp: Date.now(),
    connectedCameras: Object.values(cameras).filter(c => c.connected).length,
    totalSseClients: Object.values(sseClients).reduce((sum, s) => sum + s.size, 0),
  });
});

// ── Start ────────────────────────────────────────────────────────────────────
server.listen(HTTP_PORT, () => {
  console.log(`✅ Server running on http://localhost:${HTTP_PORT}`);
  console.log(`✅ WebSocket: ws://localhost:${HTTP_PORT}/stream`);
  console.log(`\n📡 API Endpoints:`);
  console.log(`   GET  /api/cameras           - List all cameras`);
  console.log(`   GET  /api/frame/:id         - Get latest JPEG frame`);
  console.log(`   GET  /api/stream/:id        - MJPEG video stream`);
  console.log(`   GET  /api/events/:id        - SSE event stream (browser)`);
  console.log(`   GET  /api/health            - Server health check`);
});