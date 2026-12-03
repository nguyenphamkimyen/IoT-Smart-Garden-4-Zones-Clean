const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const mqtt = require('mqtt');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static(path.join(__dirname, 'public')));

const PORT = Number(process.env.PORT || 3000);
const MQTT_HOST = process.env.MQTT_HOST || '192.168.1.100';
const MQTT_PORT = Number(process.env.MQTT_PORT || 8883);
const MQTT_USER = process.env.MQTT_USER || 'backend_server';
const MQTT_PASS = process.env.MQTT_PASS || 'YOUR_MQTT_PASSWORD';
const MQTT_CA_PATH = process.env.MQTT_CA_PATH || path.join(__dirname, 'certs', 'ca.crt');

// Lưu trữ trạng thái thời gian thực của 4 khu vực (1 Khu thật + 3 Khu giả lập)
const farmState = {
  zone_a: { name: 'Khu A - Nhà kính chính (Cảm biến Thật)', temp: 0, hum: 0, soil: 0, pump: false, mode: 'AUTO', threshold: 40, online: false, lastSeen: null },
  zone_b: { name: 'Khu B - Vườn rau thủy canh (Giả lập)', temp: 26.8, hum: 72, soil: 62, pump: false, mode: 'AUTO', threshold: 45, online: true, lastSeen: new Date().toLocaleTimeString() },
  zone_c: { name: 'Khu C - Vườn ươm giống (Giả lập)', temp: 28.1, hum: 68, soil: 50, pump: false, mode: 'AUTO', threshold: 45, online: true, lastSeen: new Date().toLocaleTimeString() },
  zone_d: { name: 'Khu D - Cây ăn trái (Giả lập)', temp: 31.2, hum: 60, soil: 38, pump: true, mode: 'AUTO', threshold: 40, online: true, lastSeen: new Date().toLocaleTimeString() }
};

const alertLogs = [];

const mqttOptions = {
  host: MQTT_HOST,
  port: MQTT_PORT,
  protocol: 'mqtts',
  username: MQTT_USER,
  password: MQTT_PASS,
  rejectUnauthorized: true
};

if (fs.existsSync(MQTT_CA_PATH)) {
  mqttOptions.ca = [fs.readFileSync(MQTT_CA_PATH)];
}

// Kết nối MQTTS tới Mosquitto Broker
const mqttClient = mqtt.connect(mqttOptions);

mqttClient.on('connect', () => {
  console.log(`[MQTTS] Backend đã kết nối bảo mật tới Broker ${MQTT_HOST}:${MQTT_PORT}`);
  mqttClient.subscribe('farm/#');
});

mqttClient.on('error', (err) => {
  console.error('[MQTTS Lỗi]:', err.message);
});

// Nhận dữ liệu từ Khu A thật gửi lên qua Gateway
mqttClient.on('message', (topic, message) => {
  try {
    const parts = topic.split('/'); // farm / zone_a / telemetry
    if (parts.length < 3) return;
    const zoneId = parts[1];
    const type = parts[2];
    const payload = JSON.parse(message.toString());

    if (!farmState[zoneId]) return;

    if (type === 'telemetry') {
      farmState[zoneId].temp = payload.temp ?? farmState[zoneId].temp;
      farmState[zoneId].hum = payload.hum ?? farmState[zoneId].hum;
      farmState[zoneId].soil = payload.soil ?? farmState[zoneId].soil;
      if (payload.pump !== undefined) farmState[zoneId].pump = Boolean(payload.pump);
      farmState[zoneId].online = true;
      farmState[zoneId].lastSeen = new Date().toLocaleTimeString();
    } else if (type === 'status') {
      if (payload.pump !== undefined) farmState[zoneId].pump = Boolean(payload.pump);
      if (payload.mode) farmState[zoneId].mode = payload.mode;
      if (payload.online !== undefined) farmState[zoneId].online = Boolean(payload.online);
      farmState[zoneId].lastSeen = new Date().toLocaleTimeString();
    } else if (type === 'alert') {
      alertLogs.unshift({
        time: new Date().toLocaleTimeString(),
        zone: farmState[zoneId].name,
        msg: payload.msg || 'Cảnh báo bất thường từ cảm biến'
      });
      if (alertLogs.length > 15) alertLogs.pop();
    }

    broadcastState();
  } catch (e) {
    console.error('[Lỗi parse JSON]:', e.message);
  }
});

// Giả lập biến thiên dữ liệu thực tế cho Khu B, Khu C và Khu D mỗi 3 giây
setInterval(() => {
  ['zone_b', 'zone_c', 'zone_d'].forEach((id) => {
    const z = farmState[id];
    z.temp = Number((z.temp + (Math.random() * 0.6 - 0.3)).toFixed(1));
    z.hum = Math.min(95, Math.max(40, Math.round(z.hum + (Math.random() * 2 - 1))));
    if (z.pump) {
      z.soil = Math.min(85, z.soil + 2);
      if (z.mode === 'AUTO' && z.soil >= z.threshold + 15) z.pump = false;
    } else {
      z.soil = Math.max(20, z.soil - 1);
      if (z.mode === 'AUTO' && z.soil < z.threshold) z.pump = true;
    }
    z.lastSeen = new Date().toLocaleTimeString();
  });
  broadcastState();
}, 3000);

function broadcastState() {
  const data = JSON.stringify({ type: 'STATE_UPDATE', farmState, alertLogs });
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) client.send(data);
  });
}

// Xử lý lệnh điều khiển từ Web Dashboard gửi xuống Khu A thật hoặc 3 khu giả lập
wss.on('connection', (ws) => {
  ws.send(JSON.stringify({ type: 'STATE_UPDATE', farmState, alertLogs }));

  ws.on('message', (raw) => {
    try {
      const cmd = JSON.parse(raw.toString());
      const { zoneId, action, value } = cmd;
      if (!farmState[zoneId]) return;

      const isRealNode = (zoneId === 'zone_a');

      if (action === 'TOGGLE_PUMP') {
        const targetState = !farmState[zoneId].pump;
        farmState[zoneId].mode = 'MANUAL';
        if (isRealNode) {
          mqttClient.publish(`farm/zone_a/command`, JSON.stringify({ pump: targetState ? 1 : 0, mode: 'MANUAL' }), { qos: 1 });
        } else {
          farmState[zoneId].pump = targetState;
        }
      } else if (action === 'SET_MODE') {
        farmState[zoneId].mode = value;
        if (isRealNode) {
          mqttClient.publish(`farm/zone_a/config`, JSON.stringify({ mode: value, threshold: farmState[zoneId].threshold }), { qos: 1 });
        }
      } else if (action === 'SET_THRESHOLD') {
        farmState[zoneId].threshold = Number(value);
        if (isRealNode) {
          mqttClient.publish(`farm/zone_a/config`, JSON.stringify({ mode: farmState[zoneId].mode, threshold: Number(value) }), { qos: 1 });
        }
      }
      broadcastState();
    } catch (e) {
      console.error('[WS Lỗi]:', e.message);
    }
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[WEB] Dashboard đang chạy tại: http://localhost:${PORT}`);
});