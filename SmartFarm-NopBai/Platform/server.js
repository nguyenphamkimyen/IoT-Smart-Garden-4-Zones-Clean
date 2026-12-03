const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const mqtt = require('mqtt');
const multer = require('multer');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

['certs', 'firmware_ota', 'data', 'public'].forEach(dir => {
  const fullPath = path.join(__dirname, dir);
  if (!fs.existsSync(fullPath)) fs.mkdirSync(fullPath, { recursive: true });
});

const storage = multer.diskStorage({
  destination: (req, file, cb) => cb(null, path.join(__dirname, 'firmware_ota')),
  filename: (req, file, cb) => cb(null, `${Date.now()}_${file.originalname}`)
});
const upload = multer({ storage });

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));
app.use('/ota-files', express.static(path.join(__dirname, 'firmware_ota')));

// ==========================================
// 1. DU LIEU KHOI TAO & PHAN QUYEN THONG BAO
// ==========================================
const DB_PATH = path.join(__dirname, 'data', 'db.json');

const defaultData = {
  systemConfig: {
    telegramBotToken: process.env.TELEGRAM_BOT_TOKEN || ''
  },
  users: [
    {
      id: 'u1', username: 'admin', password: process.env.ADMIN_PASS || 'CHANGE_ME_ADMIN_PASS',
      fullName: 'Tenant Administrator', role: 'ADMIN',
      apiKey: process.env.ADMIN_API_KEY || 'YOUR_ADMIN_API_KEY',
      allowedZones: ['zone_a', 'zone_b', 'zone_c', 'zone_d'], permission: 'WRITE',
      receiveAlerts: true, telegramChatId: ''
    },
    {
      id: 'u2', username: 'chuvuon', password: process.env.OWNER_PASS || 'CHANGE_ME_OWNER_PASS',
      fullName: 'Chu Nong Trai (Owner)', role: 'OWNER',
      apiKey: process.env.OWNER_API_KEY || 'YOUR_OWNER_API_KEY',
      allowedZones: ['zone_a', 'zone_b', 'zone_c', 'zone_d'], permission: 'WRITE',
      receiveAlerts: true, telegramChatId: ''
    },
    {
      id: 'u3', username: 'nhanvien1', password: process.env.STAFF_PASS || 'CHANGE_ME_STAFF_PASS',
      fullName: 'Ky thuat vien Khu A & B', role: 'STAFF',
      apiKey: process.env.STAFF_API_KEY || 'YOUR_STAFF_API_KEY',
      allowedZones: ['zone_a', 'zone_b'], permission: 'WRITE',
      receiveAlerts: true, telegramChatId: ''
    },
    {
      id: 'u4', username: 'xem1', password: process.env.VIEWER_PASS || 'CHANGE_ME_VIEWER_PASS',
      fullName: 'Giam sat vien (Chi xem)', role: 'STAFF',
      apiKey: process.env.VIEWER_API_KEY || 'YOUR_VIEWER_API_KEY',
      allowedZones: ['zone_a', 'zone_b', 'zone_c', 'zone_d'], permission: 'READ',
      receiveAlerts: false, telegramChatId: ''
    }
  ],
  devices: [
    { id: 'dev_gw', name: 'ESP32-S3 Gateway (Gan Router)', type: 'Gateway (MQTTS + ESP-NOW)', zoneId: 'ALL', token: 'gateway_s3', fwVersion: 'v3.0.0', online: false, lastSeen: 'Chua ket noi' },
    { id: 'dev_a', name: 'ESP32-S3 Field Node (Khu A)', type: 'Node Cam bien (ESP-NOW)', zoneId: 'zone_a', token: 'node_a_s3', fwVersion: 'v3.0.0', online: false, lastSeen: 'Chua ket noi' }
  ],
  firmwares: [
    { id: 'fw1', version: 'v3.0.0', target: 'ESP32-S2 / S3', filename: 'baseline_v3.0.0.bin', uploadedAt: '28/11/2026', notes: 'Ban chuan: MQTTS 8883 + ESP-NOW + Offline Buffer + Fail-safe' }
  ],
  zones: {
    zone_a: {
      id: 'zone_a', name: 'Khu_A', crop: 'Cai mam', isReal: true,
      temp: 30.4, hum: 65, soil: 0, weather: 'TANH RAO', tank: 'DU NUOC',
      pump: false, roof: true, siren: false, mode: 'AUTO',
      soilThreshold: 50, tempThreshold: 29.5,
      fwVersion: 'v3.0.0', rssi: -54, uptime: '0m',
      online: false, lastHeartbeat: 0, lastSeen: 'Chua ket noi', history: [], cmdLogs: []
    },
    zone_b: {
      id: 'zone_b', name: 'Khu_B', crop: 'Xa lach', isReal: false,
      temp: 31.4, hum: 68, soil: 58, weather: 'TANH RAO', tank: 'DU NUOC',
      pump: false, roof: true, siren: false, mode: 'AUTO',
      soilThreshold: 45, tempThreshold: 32.0,
      fwVersion: 'v3.0.0', rssi: -61, uptime: '12h 40m',
      online: true, lastHeartbeat: Date.now(), lastSeen: new Date().toLocaleTimeString(), history: [], cmdLogs: []
    },
    zone_c: {
      id: 'zone_c', name: 'Khu_C', crop: 'Cai ngot', isReal: false,
      temp: 26.0, hum: 75, soil: 74, weather: 'TANH RAO', tank: 'DU NUOC',
      pump: true, roof: true, siren: false, mode: 'AUTO',
      soilThreshold: 50, tempThreshold: 31.0,
      fwVersion: 'v3.0.0', rssi: -58, uptime: '12h 40m',
      online: true, lastHeartbeat: Date.now(), lastSeen: new Date().toLocaleTimeString(), history: [], cmdLogs: []
    },
    zone_d: {
      id: 'zone_d', name: 'Khu_D', crop: 'Chua cau hinh', isReal: false,
      temp: 32.7, hum: 58, soil: 35, weather: 'TANH RAO', tank: 'DU NUOC',
      pump: false, roof: false, siren: false, mode: 'AUTO',
      soilThreshold: 40, tempThreshold: 32.0,
      fwVersion: 'v3.0.0', rssi: -65, uptime: '12h 40m',
      online: true, lastHeartbeat: Date.now(), lastSeen: new Date().toLocaleTimeString(), history: [], cmdLogs: []
    }
  },
  alerts: []
};

let db = fs.existsSync(DB_PATH) ? JSON.parse(fs.readFileSync(DB_PATH, 'utf8')) : defaultData;
if (!db.systemConfig) db.systemConfig = { telegramBotToken: process.env.TELEGRAM_BOT_TOKEN || '' };
if (!db.systemConfig.telegramBotToken && process.env.TELEGRAM_BOT_TOKEN) {
  db.systemConfig.telegramBotToken = process.env.TELEGRAM_BOT_TOKEN;
}
if (db.zones && db.zones.zone_a) db.zones.zone_a.isReal = true;

function saveDB() {
  fs.writeFileSync(DB_PATH, JSON.stringify(db, null, 2));
}

function normalizeZoneId(rawId) {
  if (rawId === 'node-a' || rawId === 'node_a') return 'zone_a';
  return rawId;
}

const alertCooldowns = {};
const ALERT_COOLDOWN_MS = 60000;

function canEmitAlert(key) {
  const now = Date.now();
  const last = alertCooldowns[key] || 0;
  if (now - last < ALERT_COOLDOWN_MS) return false;
  alertCooldowns[key] = now;
  return true;
}

async function dispatchZoneAlert(zoneId, zoneName, type, severity, msg) {
  const recipients = db.users.filter(u => u.receiveAlerts && u.allowedZones.includes(zoneId));
  const recipientNames = recipients.map(u => u.username).join(', ') || 'Khong co';

  db.alerts.unshift({
    id: Date.now(),
    time: new Date().toLocaleString('vi-VN'),
    zoneId,
    zone: zoneName,
    type,
    severity,
    status: 'Chua xu ly',
    notifiedTo: recipientNames,
    msg
  });
  if (db.alerts.length > 30) db.alerts.pop();
  saveDB();

  notifyClients({
    type: 'ZONE_ALERT',
    zoneId,
    targetUsernames: recipients.map(u => u.username),
    message: `[${zoneName}] ${msg}`
  });

  const botToken = db.systemConfig.telegramBotToken || process.env.TELEGRAM_BOT_TOKEN;
  if (botToken) {
    for (const u of recipients) {
      if (u.telegramChatId) {
        try {
          await fetch(`https://api.telegram.org/bot${botToken}/sendMessage`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              chat_id: u.telegramChatId,
              text: `SMARTFARM CANH BAO [${zoneName}]\n• Su co: ${type}\n• Muc do: ${severity}\n• Chi tiet: ${msg}\n• Thoi gian: ${new Date().toLocaleTimeString('vi-VN')}`
            })
          });
        } catch (err) {
          console.error('[Telegram Send Error]:', err.message);
        }
      }
    }
  }
}

function evaluateTelemetryAnomalies(zoneId, z, payload, prevTank) {
  if (payload.tank !== undefined) {
    const isEmpty = !payload.tank || payload.tank === 0 || payload.tank === 'EMPTY' || payload.tank === 'CAN NUOC';
    if (isEmpty && (prevTank !== 'CAN NUOC' || canEmitAlert(`${zoneId}:TANK_EMPTY`))) {
      alertCooldowns[`${zoneId}:TANK_EMPTY`] = Date.now();
      dispatchZoneAlert(zoneId, z.name, 'Het nuoc', 'CRITICAL', `Bon nuoc tai ${z.name} da can nuoc — can kiem tra cap nuoc ngay!`);
    }
  }

  if (payload.temp !== undefined) {
    const tempVal = Number(payload.temp);
    if (Number.isNaN(tempVal) || tempVal < -10 || tempVal > 75) {
      if (canEmitAlert(`${zoneId}:TEMP_SENSOR_ERR`)) {
        dispatchZoneAlert(zoneId, z.name, 'Cam bien nhiet do that thuong', 'CRITICAL', `Gia tri nhiet do bat thuong (${payload.temp}°C) tai ${z.name}!`);
      }
    } else if (tempVal >= Math.max(40, Number(z.tempThreshold || 32) + 8)) {
      if (canEmitAlert(`${zoneId}:TEMP_HIGH`)) {
        dispatchZoneAlert(zoneId, z.name, 'Nhiet do tang cao bat thuong', 'WARNING', `Nhiet do tai ${z.name} dat ${tempVal}°C (nguong: ${z.tempThreshold}°C).`);
      }
    }
  }

  if (payload.soil !== undefined) {
    const soilVal = Number(payload.soil);
    if (Number.isNaN(soilVal) || soilVal < 0 || soilVal > 100) {
      if (canEmitAlert(`${zoneId}:SOIL_SENSOR_ERR`)) {
        dispatchZoneAlert(zoneId, z.name, 'Cam bien do am dat that thuong', 'CRITICAL', `Do am dat tra ve gia tri bat thuong (${payload.soil}%) tai ${z.name}.`);
      }
    } else if (soilVal <= 10 || soilVal >= 96) {
      if (canEmitAlert(`${zoneId}:SOIL_EXTREME`)) {
        dispatchZoneAlert(zoneId, z.name, 'Do am dat bat thuong', 'WARNING', `Do am dat tai ${z.name} o muc bat thuong: ${soilVal}%.`);
      }
    }
  }

  if (payload.hum !== undefined) {
    const humVal = Number(payload.hum);
    if (Number.isNaN(humVal) || humVal < 5 || humVal > 100) {
      if (canEmitAlert(`${zoneId}:HUM_SENSOR_ERR`)) {
        dispatchZoneAlert(zoneId, z.name, 'Cam bien do am khong khi that thuong', 'WARNING', `Do am khong khi bat thuong (${payload.hum}%) tai ${z.name}.`);
      }
    }
  }
}

// ==========================================
// 2. KET NOI MQTTS 8883 & XU LY XAC NHAN ACK
// ==========================================
const pendingCommands = {};
const MQTT_HOST = process.env.MQTT_HOST || '192.168.1.100';
const MQTT_PORT = process.env.MQTT_PORT || '8883';
const MQTT_USER = process.env.MQTT_USER || 'backend_server';
const MQTT_PASS = process.env.MQTT_PASS || 'YOUR_MQTT_PASSWORD';

const caFilePath = path.join(__dirname, 'certs', 'ca.crt');
const mqttClient = mqtt.connect(`mqtts://${MQTT_HOST}:${MQTT_PORT}`, {
  username: MQTT_USER,
  password: MQTT_PASS,
  ca: fs.existsSync(caFilePath) ? fs.readFileSync(caFilePath) : undefined,
  rejectUnauthorized: fs.existsSync(caFilePath)
});

mqttClient.on('connect', () => {
  console.log(`[MQTTS] Platform da ket noi bao mat toi ${MQTT_HOST}:${MQTT_PORT} (user: ${MQTT_USER})`);
  mqttClient.subscribe('farm/#', (err) => {
    if (!err) console.log('[MQTTS] Da subscribe topic farm/#');
  });
  mqttClient.subscribe('farm/+/ack');
});

mqttClient.on('error', (err) => {
  console.error('[MQTTS Error]:', err.message);
});

mqttClient.on('message', (topic, message) => {
  const rawText = message.toString();
  console.log(`[MQTT RX] ${topic} -> ${rawText}`);
  try {
    const parts = topic.split('/');
    if (parts.length < 3) return;
    const zoneId = normalizeZoneId(parts[1]);
    const type = parts[2];
    const payload = JSON.parse(rawText);
    const z = db.zones[zoneId];
    if (!z) return;

    if (type === 'telemetry') {
      const prevTank = z.tank;
      if (payload.temp !== undefined) z.temp = payload.temp;
      if (payload.hum !== undefined) z.hum = payload.hum;
      if (payload.soil !== undefined) z.soil = payload.soil;
      if (payload.weather !== undefined) z.weather = payload.weather ? 'CO MUA' : 'TANH RAO';
      if (payload.rain !== undefined) z.weather = payload.rain ? 'CO MUA' : 'TANH RAO';
      if (payload.tank !== undefined) {
        const isEmpty = !payload.tank || payload.tank === 0 || payload.tank === 'EMPTY' || payload.tank === 'CAN NUOC';
        z.tank = isEmpty ? 'CAN NUOC' : 'DU NUOC';
      }
      if (payload.pump !== undefined) z.pump = Boolean(payload.pump);
      if (payload.roof !== undefined) z.roof = Boolean(payload.roof);
      if (payload.siren !== undefined) z.siren = Boolean(payload.siren);
      if (payload.mode !== undefined) z.mode = payload.mode;
      if (payload.fw) z.fwVersion = payload.fw;
      if (payload.rssi !== undefined) z.rssi = payload.rssi;
      if (payload.uptime) z.uptime = payload.uptime;

      z.online = true;
      z.lastHeartbeat = Date.now();
      z.lastSeen = payload.ts || new Date().toLocaleTimeString();

      db.devices.forEach(d => {
        if (d.zoneId === zoneId || d.zoneId === 'ALL') {
          d.online = true;
          d.lastSeen = z.lastSeen;
          if (payload.fw) d.fwVersion = payload.fw;
        }
      });

      z.history.push({ time: z.lastSeen, temp: z.temp, soil: z.soil });
      if (z.history.length > 25) z.history.shift();

      evaluateTelemetryAnomalies(zoneId, z, payload, prevTank);
    } else if (type === 'ack') {
      const cmdId = payload.cmdId;
      if (cmdId && pendingCommands[cmdId]) {
        clearTimeout(pendingCommands[cmdId].timer);
        delete pendingCommands[cmdId];
      }
      const logItem = z.cmdLogs.find(l => l.cmdId === cmdId);
      if (logItem) {
        if (payload.ok) {
          logItem.status = 'Thiet bi da xac nhan';
          logItem.ackTime = new Date().toLocaleTimeString();
          if (payload.pump !== undefined) z.pump = Boolean(payload.pump);
          if (payload.roof !== undefined) z.roof = Boolean(payload.roof);
          if (payload.mode !== undefined) z.mode = payload.mode;
          notifyClients({ type: 'TOAST', level: 'success', message: `${z.name}: Thiet bi da xac nhan thuc thi lenh!` });
        } else {
          logItem.status = `Bi tu choi: ${payload.reason || 'Loi an toan'}`;
          logItem.ackTime = new Date().toLocaleTimeString();
          if (payload.prevPump !== undefined) z.pump = Boolean(payload.prevPump);
          notifyClients({ type: 'TOAST', level: 'error', message: `${z.name}: ${payload.reason || 'Thiet bi tu choi lenh!'}` });
        }
      }
    } else if (type === 'alert') {
      dispatchZoneAlert(zoneId, z.name, payload.type || 'Canh bao', payload.severity || 'CRITICAL', payload.msg || payload.message || 'Canh bao tu thiet bi');
    }
    broadcastState();
  } catch (e) {
    console.error('[MQTT Parse Error]:', e.message);
  }
});

setInterval(() => {
  const z = db.zones.zone_a;
  if (z.online && Date.now() - z.lastHeartbeat > 15000) {
    z.online = false;
    db.devices.forEach(d => { d.online = false; });
    dispatchZoneAlert('zone_a', 'Khu_A', 'Mat ket noi', 'CRITICAL', 'Mat tin hieu tu Gateway ESP32-S3 / Node A qua 15 giay (OFFLINE)');
    broadcastState();
  }
}, 4000);

setInterval(() => {
  ['zone_b', 'zone_c', 'zone_d'].forEach(id => {
    const z = db.zones[id];
    z.temp = Number((z.temp + (Math.random() * 0.6 - 0.3)).toFixed(1));
    if (z.pump) {
      z.soil = Math.min(85, z.soil + 2);
      if (z.mode === 'AUTO' && z.soil >= z.soilThreshold + 15) z.pump = false;
    } else {
      z.soil = Math.max(20, z.soil - 1);
      if (z.mode === 'AUTO' && z.soil < z.soilThreshold) z.pump = true;
    }
    if (z.mode === 'AUTO') z.roof = z.temp < z.tempThreshold;
    z.lastSeen = new Date().toLocaleTimeString();
    z.history.push({ time: z.lastSeen, temp: z.temp, soil: z.soil });
    if (z.history.length > 25) z.history.shift();
  });
  broadcastState();
}, 3000);

function getSanitizedStatePayload() {
  const sanitizedUsers = db.users.map(u => ({
    id: u.id, username: u.username, fullName: u.fullName, role: u.role,
    allowedZones: u.allowedZones, permission: u.permission,
    receiveAlerts: u.receiveAlerts, telegramChatId: u.telegramChatId
  }));
  return JSON.stringify({
    type: 'SYNC_STATE',
    db: {
      ...db,
      users: sanitizedUsers,
      systemConfig: { hasTelegramToken: Boolean(db.systemConfig.telegramBotToken || process.env.TELEGRAM_BOT_TOKEN) }
    }
  });
}

function broadcastState() {
  const payload = getSanitizedStatePayload();
  wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(payload); });
}

function notifyClients(obj) {
  const payload = JSON.stringify(obj);
  wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(payload); });
}

function auth(allowedRoles = null) {
  return (req, res, next) => {
    const key = req.headers['x-api-key'] || req.query.apiKey;
    const user = db.users.find(u => u.apiKey === key);
    if (!user) return res.status(401).json({ error: '401 Unauthorized: Sai hoac thieu API Key' });
    if (allowedRoles && !allowedRoles.includes(user.role)) {
      return res.status(403).json({ error: `403 Forbidden: Vai tro '${user.role}' khong co quyen nay!` });
    }
    req.user = user;
    next();
  };
}

// ==========================================
// 3. REST API ENDPOINTS
// ==========================================
app.post('/api/login', (req, res) => {
  const { username, password } = req.body;
  const user = db.users.find(u => u.username === username && u.password === password);
  if (!user) return res.status(401).json({ error: 'Sai ten dang nhap hoac mat khau!' });
  const safeUser = {
    id: user.id, username: user.username, fullName: user.fullName,
    role: user.role, apiKey: user.apiKey, allowedZones: user.allowedZones,
    permission: user.permission, receiveAlerts: user.receiveAlerts
  };
  res.json({ status: 'ok', user: safeUser });
});

app.get('/api/v1/zones', auth(['ADMIN']), (req, res) => {
  res.json({ status: 'success', timestamp: new Date().toISOString(), zones: db.zones });
});

app.post('/api/telegram-config', auth(['ADMIN', 'OWNER']), (req, res) => {
  db.systemConfig.telegramBotToken = req.body.botToken || '';
  saveDB();
  broadcastState();
  res.json({ status: 'ok' });
});

app.post('/api/alerts/test', auth(['ADMIN', 'OWNER']), async (req, res) => {
  const zoneId = req.body.zoneId || 'zone_a';
  const z = db.zones[zoneId] || db.zones.zone_a;
  const type = req.body.type || 'Het nuoc';
  const severity = req.body.severity || 'CRITICAL';
  const msg = req.body.msg || `Bon nuoc tai ${z.name} da can nuoc!`;

  await dispatchZoneAlert(z.id, z.name, type, severity, msg);
  res.json({ status: 'ok', zone: z.name });
});

app.post('/api/zones/:id/control', auth(), (req, res) => {
  const zoneId = req.params.id;
  const z = db.zones[zoneId];
  if (!z) return res.status(404).json({ error: 'Khong tim thay khu vuc' });

  if (!req.user.allowedZones.includes(zoneId) || req.user.permission !== 'WRITE') {
    return res.status(403).json({ error: `Tai khoan '${req.user.username}' chi co quyen XEM hoac khong quan ly ${z.name}!`, rollback: true });
  }

  if (!z.online) {
    return res.status(409).json({
      error: `Thiet bi tai ${z.name} dang mat ket noi (OFFLINE).`,
      rollback: true, zone: z
    });
  }

  const prevSnapshot = { mode: z.mode, pump: z.pump, roof: z.roof };
  const { mode, pump, roof } = req.body;
  let cmdText = '';

  if (mode !== undefined) { z.mode = mode; cmdText = `Che do: ${mode === 'AUTO' ? 'Tu dong' : 'Thu cong'}`; }
  if (pump !== undefined) { z.pump = Boolean(pump); z.mode = 'MANUAL'; cmdText = `May bom: ${z.pump ? 'BAT' : 'TAT'}`; }
  if (roof !== undefined) { z.roof = Boolean(roof); z.mode = 'MANUAL'; cmdText = `Mai che: ${z.roof ? 'MO' : 'DONG'}`; }

  const cmdId = 'cmd_' + Date.now();
  const logEntry = {
    cmdId, command: cmdText,
    status: z.isReal ? 'Dang cho thiet bi xac nhan...' : 'Thiet bi da xac nhan',
    sentTime: new Date().toLocaleTimeString(),
    ackTime: z.isReal ? '--' : new Date().toLocaleTimeString(),
    sender: req.user.username
  };
  z.cmdLogs.unshift(logEntry);
  if (z.cmdLogs.length > 15) z.cmdLogs.pop();

  if (z.isReal) {
    const cmdTopic = z.id === 'zone_a' ? 'farm/node-a/command' : `farm/${z.id}/command`;
    mqttClient.publish(cmdTopic, JSON.stringify({
      cmdId, mode: z.mode, pump: z.pump ? 1 : 0, roof: z.roof ? 1 : 0
    }), { qos: 1 });

    const timer = setTimeout(() => {
      z.mode = prevSnapshot.mode;
      z.pump = prevSnapshot.pump;
      z.roof = prevSnapshot.roof;
      logEntry.status = 'Loi Timeout (Thiet bi khong phan hoi)';
      delete pendingCommands[cmdId];
      broadcastState();
      notifyClients({ type: 'TOAST', level: 'error', message: `${z.name} khong phan hoi lenh sau 3.5s!` });
    }, 3500);

    pendingCommands[cmdId] = { timer, prevSnapshot };
  }

  saveDB();
  broadcastState();
  res.json({ status: 'ok', zone: z });
});

app.post('/api/zones/:id/config', auth(), (req, res) => {
  const zoneId = req.params.id;
  const z = db.zones[zoneId];
  if (!z) return res.status(404).json({ error: 'Khong tim thay khu vuc' });
  if (!req.user.allowedZones.includes(zoneId) || req.user.permission !== 'WRITE') {
    return res.status(403).json({ error: 'Ban khong co quyen chinh sua cau hinh khu vuc nay!' });
  }

  const { crop, soilThreshold, tempThreshold } = req.body;
  if (crop !== undefined) z.crop = crop;
  if (soilThreshold !== undefined) z.soilThreshold = Number(soilThreshold);
  if (tempThreshold !== undefined) z.tempThreshold = Number(tempThreshold);

  if (z.isReal) {
    const cfgTopic = z.id === 'zone_a' ? 'farm/node-a/config' : `farm/${z.id}/config`;
    mqttClient.publish(cfgTopic, JSON.stringify({
      mode: z.mode, soilThreshold: z.soilThreshold, tempThreshold: z.tempThreshold
    }), { qos: 1 });
  }
  saveDB();
  broadcastState();
  res.json({ status: 'ok', zone: z });
});

app.post('/api/wifi-provision', auth(['ADMIN', 'OWNER']), (req, res) => {
  const { ssid, password } = req.body;
  if (!ssid) return res.status(400).json({ error: 'Vui long nhap Ten Wi-Fi moi (SSID)' });
  mqttClient.publish('farm/gateway/wifi', JSON.stringify({ ssid, password }), { qos: 1 });
  dispatchZoneAlert('zone_a', 'Gateway', 'Cau hinh Wi-Fi', 'INFO', `[${req.user.fullName}] da cap nhat Wi-Fi "${ssid}" cho Gateway`);
  broadcastState();
  res.json({ status: 'ok' });
});

app.post('/api/devices', auth(['ADMIN', 'OWNER']), (req, res) => {
  const { name, type, zoneId, token } = req.body;
  if (!name || !token) return res.status(400).json({ error: 'Thieu ten thiet bi hoac Token dinh danh' });
  const newDev = { id: 'dev_' + Date.now(), name, type, zoneId, token, fwVersion: 'v3.0.0', online: false, lastSeen: 'Cho ket noi lan dau' };
  db.devices.push(newDev);
  if (db.zones[zoneId]) db.zones[zoneId].isReal = true;
  saveDB();
  broadcastState();
  res.json({ status: 'ok', device: newDev });
});

app.post('/api/users', auth(['ADMIN', 'OWNER']), (req, res) => {
  const { username, password, fullName, allowedZones, permission, receiveAlerts, telegramChatId } = req.body;
  if (!username || !fullName) return res.status(400).json({ error: 'Thieu thong tin tai khoan' });
  if (db.users.find(u => u.username === username)) return res.status(400).json({ error: 'Ten dang nhap da ton tai!' });

  const newUser = {
    id: 'u_' + Date.now(),
    username,
    password: password || 'CHANGE_ME_PASSWORD',
    fullName,
    role: 'STAFF',
    apiKey: `${username}-key-${Math.floor(1000 + Math.random() * 9000)}`,
    allowedZones: allowedZones && allowedZones.length ? allowedZones : ['zone_a'],
    permission: permission || 'READ',
    receiveAlerts: Boolean(receiveAlerts),
    telegramChatId: telegramChatId || ''
  };
  db.users.push(newUser);
  saveDB();
  broadcastState();
  res.json({ status: 'ok', user: newUser });
});

app.post('/api/users/:id/toggle-alert', auth(['ADMIN', 'OWNER']), (req, res) => {
  const target = db.users.find(u => u.id === req.params.id);
  if (!target) return res.status(404).json({ error: 'Khong tim thay nhan vien' });
  target.receiveAlerts = !target.receiveAlerts;
  saveDB();
  broadcastState();
  res.json({ status: 'ok', receiveAlerts: target.receiveAlerts });
});

app.post('/api/ota/upload', auth(['ADMIN']), upload.single('firmware'), (req, res) => {
  const { version, target, notes } = req.body;
  if (!req.file || !version) return res.status(400).json({ error: 'Thieu file .bin hoac so phien ban' });
  const fwItem = {
    id: 'fw_' + Date.now(), version, target: target || 'ESP32-S2 / S3',
    filename: req.file.filename, uploadedAt: new Date().toLocaleString('vi-VN'), notes: notes || ''
  };
  db.firmwares.unshift(fwItem);
  saveDB();
  broadcastState();
  res.json({ status: 'ok', firmware: fwItem });
});

app.post('/api/ota/deploy-all', auth(['ADMIN']), (req, res) => {
  const { firmwareId } = req.body;
  const fw = db.firmwares.find(f => f.id === firmwareId);
  if (!fw) return res.status(404).json({ error: 'Khong tim thay goi Firmware' });

  const downloadUrl = `http://${MQTT_HOST}:3000/ota-files/${fw.filename}`;
  mqttClient.publish('farm/broadcast/ota', JSON.stringify({ version: fw.version, url: downloadUrl }), { qos: 1 });
  ['zone_b', 'zone_c', 'zone_d'].forEach(id => { db.zones[id].fwVersion = fw.version; });
  dispatchZoneAlert('zone_a', 'Toan he thong', 'Cap nhat OTA Hang loat', 'WARNING', `[Tenant Admin] da cap nhat Firmware ${fw.version} cho tat ca cac khu!`);
  saveDB();
  broadcastState();
  res.json({ status: 'ok', url: downloadUrl });
});

app.post('/api/alerts/:id/ack', auth(), (req, res) => {
  const alert = db.alerts.find(a => a.id == req.params.id);
  if (alert) { alert.status = 'Da xu ly'; saveDB(); broadcastState(); }
  res.json({ status: 'ok' });
});

wss.on('connection', (ws) => {
  ws.send(getSanitizedStatePayload());
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`[PLATFORM] SmartFarm IoT Server san sang tai port ${PORT} (MQTT: ${MQTT_HOST}:${MQTT_PORT})`);
});