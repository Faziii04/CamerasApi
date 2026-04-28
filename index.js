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

// Store camera data
const cameras = {};    // cameraId -> { ws, latestFrame, timestamp }

// WebSocket server for camera connections
wss.on('connection', (ws, req) => {
  let cameraId = null;
  const clientIP = req.socket.remoteAddress;
  
  console.log(`🔌 New WebSocket connection from ${clientIP}`);

  ws.on('message', (data) => {
    console.log(`📨 Received data from ${clientIP}: ${Buffer.isBuffer(data) ? 'BINARY' : 'TEXT'} (${data.length} bytes)`);
    
    // Try to parse as JSON first (handle both string and binary JSON)
    let jsonMessage = null;
    if (typeof data === 'string') {
      try {
        jsonMessage = JSON.parse(data);
      } catch (e) {
        // Not JSON string
      }
    } else if (Buffer.isBuffer(data)) {
      // Try to parse binary data as JSON text (for registration messages)
      try {
        const text = data.toString('utf8');
        jsonMessage = JSON.parse(text);
      } catch (e) {
        // Not JSON binary data
      }
    }
    
    // Handle JSON registration message
    if (jsonMessage && jsonMessage.type === 'register' && jsonMessage.cameraId) {
      cameraId = jsonMessage.cameraId;
      cameras[cameraId] = {
        ws,
        latestFrame: null,
        timestamp: Date.now(),
        connected: true
      };
      console.log(`✅ Camera registered: ${cameraId} from ${clientIP}`);
      return;
    }
    
    // Handle binary JPEG frames
    if (Buffer.isBuffer(data)) {
      // Check if it's JPEG
      const isJpeg = data[0] === 0xff && data[1] === 0xd8 && data[2] === 0xff;
      console.log(`   → Binary data - JPEG: ${isJpeg ? 'YES' : 'NO'}`);
      
      if (!cameraId && isJpeg) {
        // Auto-register if first frame is JPEG but no ID received
        console.log(`🔍 Auto-detecting camera from JPEG frame...`);
        cameraId = `cam_${clientIP.split(':').pop()}`;
        cameras[cameraId] = {
          ws,
          latestFrame: data,
          timestamp: Date.now(),
          connected: true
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


// Get list of connected cameras
app.get('/api/cameras', (req, res) => {
  const cameraList = Object.keys(cameras).map(id => ({
    id,
    connected: cameras[id].connected,
    hasFrame: !!cameras[id].latestFrame,
    frameSize: cameras[id].latestFrame?.length || 0,
    lastUpdate: cameras[id].timestamp
  }));
  
  res.json({ cameras: cameraList });
});

// Get latest frame from a specific camera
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

// Stream video from a specific camera (MJPEG format)
app.get('/api/stream/:cameraId', (req, res) => {
res.setHeader('Content-Type', 'multipart/x-mixed-replace; boundary=frame');
  res.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate');
  res.setHeader('Pragma', 'no-cache');
  res.setHeader('Expires', '0');
  res.setHeader('X-Accel-Buffering', 'no'); // This is the magic one for proxies!

  const { cameraId } = req.params;
  const camera = cameras[cameraId];

  if (!camera) {
    return res.status(404).json({ error: `Camera ${cameraId} not found` });
  }

  res.setHeader('Content-Type', 'multipart/x-mixed-replace; boundary=frame');
  res.setHeader('Connection', 'keep-alive');

  let frameInterval = setInterval(() => {
    if (camera.latestFrame) {
      const boundary = '--frame\r\n';
      const contentType = 'Content-Type: image/jpeg\r\n';
      const contentLength = `Content-Length: ${camera.latestFrame.length}\r\n`;
      const timestamp = `X-Timestamp: ${camera.timestamp}\r\n\r\n`;

      res.write(boundary);
      res.write(contentType);
      res.write(contentLength);
      res.write(timestamp);
      res.write(camera.latestFrame);
      res.write('\r\n');
    }
  }, 10); // ~20fps

  req.on('close', () => {
    clearInterval(frameInterval);
    console.log(`📡 Stream client disconnected from ${cameraId}`);
  });
});

// Health check endpoint
app.get('/api/health', (req, res) => {
  res.json({ 
    status: 'ok',
    timestamp: Date.now(),
    connectedCameras: Object.values(cameras).filter(c => c.connected).length
  });
});

server.listen(HTTP_PORT, () => {
  console.log(`✅ API Server running on http://localhost:${HTTP_PORT}`);
  console.log(`✅ WebSocket: ws://localhost:${HTTP_PORT}/stream`);
  console.log(`\n📡 API Endpoints:`);
  console.log(`   GET  /api/cameras         - List all cameras`);
  console.log(`   GET  /api/frame/:id       - Get latest frame`);
  console.log(`   GET  /api/stream/:id      - Stream video (MJPEG)`);
  console.log(`   GET  /api/health         - Server health check`);
});