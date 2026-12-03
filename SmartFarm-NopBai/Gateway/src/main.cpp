#include <Arduino.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <HTTPClient.h>
#include <Update.h>
#include <PubSubClient.h>
#include <WebServer.h>
#include <Preferences.h>
#include <esp_now.h>
#include <esp_wifi.h>
#include <ArduinoOTA.h>
#include <string.h>
#include <math.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>

// ================== CAU HINH AP CAU HINH & OTA ==================
#define AP_SETUP_SSID "Gateway_Setup_AP"
#define AP_SETUP_PASS "CHANGE_ME_AP_PASS"
#define AP_KENH_MAC_DINH 1

#define OTA_HOSTNAME "esp32s3-gateway"
#define OTA_PASSWORD ""
#define FW_VERSION_STR "v3.0.0"

// MAC mau (thay bang MAC Node A thuc te khi test local)
#define NODE_A_MAC {0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF}
#define AUTO_HOC_MAC 1

#define MAX_THU_LAI 3
#define THOI_GIAN_CHO_ACK 1000
#define NODE_MAT_KET_NOI_MS 8000
#define CHU_KY_IN_TRANG_THAI 10000
#define CHU_KY_QUANG_BA_KENH 1500

// ================== CAU HINH MQTT TLS (GIA TRI MAU) ==================
#define MQTT_HOST "192.168.1.100"
#define MQTT_PORT 8883
#define MQTT_USER "gateway_s3"
#define MQTT_PASS "YOUR_MQTT_PASSWORD"
#define MQTT_CLIENT_ID "esp32s3_gateway_node_a"

#define TOPIC_TELEMETRY "farm/node-a/telemetry"
#define TOPIC_STATUS "farm/node-a/status"
#define TOPIC_ALERT "farm/node-a/alert"
#define TOPIC_COMMAND "farm/node-a/command"
#define TOPIC_CONFIG "farm/node-a/config"
#define TOPIC_ACK "farm/node-a/ack"
#define TOPIC_OTA_BCAST "farm/broadcast/ota"

// 0 = xac thuc CA_CERT (khuyen nghi khi chay that)
#define ALLOW_INSECURE_TLS 0

static const char* CA_CERT = R"EOF(
-----BEGIN CERTIFICATE-----
REPLACE_WITH_YOUR_CA_CERTIFICATE_PEM
-----END CERTIFICATE-----
)EOF";

// ================== GOI TIN ESP-NOW (KHOP NODE A) ==================
typedef struct __attribute__((packed)) {
  uint8_t msgType; // 1 = Telemetry/Beacon -> Gateway, 2 = Command -> Node A
  float temp;
  float hum;
  int soil;
  bool weather;
  bool tank;
  bool pump;
  bool roof;
  char cmdId[24];
  char mode[10];
  int soilThreshold;
  float tempThreshold;
  bool ok;
} EspNowPacket;

struct RxItem {
  uint8_t mac[6];
  EspNowPacket pkt;
};

struct Pending {
  bool active;
  EspNowPacket cmd;
  uint8_t tries;
  unsigned long sentAt;
};

// ================== BIEN TOAN CUC ==================
Preferences prefs;
WebServer server(80);
WiFiClientSecure tlsClient;
PubSubClient mqttClient(tlsClient);
QueueHandle_t rxQueue = NULL;

String savedSsid = "";
String savedPass = "";
bool staConnected = false;
bool apActive = false;

uint8_t nodeAMac[6] = NODE_A_MAC;
uint8_t kenhHoatDong = AP_KENH_MAC_DINH;

EspNowPacket lastPkt = {};
EspNowPacket lastPrinted = {};
bool coGoi = false;
bool nodeOnline = false;
bool canhBaoHetNuocDaGui = false;
unsigned long lastRxMs = 0;
unsigned long lastPrintMs = 0;
unsigned long lastBeaconMs = 0;
unsigned long lastMqttRetryMs = 0;
bool otaReady = false;

volatile bool httpOtaPending = false;
String httpOtaVersion = "";
String httpOtaUrl = "";

uint32_t cmdCounter = 0;
char lastMqttCmdId[24] = "";
Pending pending = {};

void guiLenh(const char *mode, bool roof, bool pump, int soilThr, float tempThr, const char *externalCmdId = nullptr);

void inMac(const uint8_t *m) {
  Serial.printf("%02X:%02X:%02X:%02X:%02X:%02X", m[0], m[1], m[2], m[3], m[4], m[5]);
}

uint8_t layKenhHienTai() {
  if (WiFi.status() == WL_CONNECTED && WiFi.channel() >= 1 && WiFi.channel() <= 13) {
    return (uint8_t)WiFi.channel();
  }
  uint8_t primary = AP_KENH_MAC_DINH;
  wifi_second_chan_t second = WIFI_SECOND_CHAN_NONE;
  if (esp_wifi_get_channel(&primary, &second) == ESP_OK && primary >= 1 && primary <= 13) {
    return primary;
  }
  return AP_KENH_MAC_DINH;
}

void damBaoPeer(const uint8_t *mac, uint8_t ch) {
  if (!mac) return;
  esp_now_peer_info_t peer = {};
  memcpy(peer.peer_addr, mac, 6);
  peer.channel = ch;
  peer.encrypt = false;
  if (esp_now_is_peer_exist(mac)) esp_now_mod_peer(&peer);
  else esp_now_add_peer(&peer);
}

void dongBoKenhVoiWiFi() {
  uint8_t chMoi = layKenhHienTai();
  if (chMoi != kenhHoatDong) {
    kenhHoatDong = chMoi;
    Serial.printf("[KENH] Gateway cap nhat kenh ESP-NOW theo Wi-Fi: kenh %u\n", kenhHoatDong);
  }
  esp_wifi_set_channel(kenhHoatDong, WIFI_SECOND_CHAN_NONE);
  damBaoPeer(nodeAMac, kenhHoatDong);
}

// ================== MQTT TLS ==================
int trichSoNguyen(const String &payload, const char *key, int fallbackVal) {
  String pat = "\"" + String(key) + "\"";
  int idx = payload.indexOf(pat);
  if (idx < 0) return fallbackVal;
  int colon = payload.indexOf(':', idx + pat.length());
  if (colon < 0) return fallbackVal;
  return payload.substring(colon + 1).toInt();
}

float trichSoThuc(const String &payload, const char *key, float fallbackVal) {
  String pat = "\"" + String(key) + "\"";
  int idx = payload.indexOf(pat);
  if (idx < 0) return fallbackVal;
  int colon = payload.indexOf(':', idx + pat.length());
  if (colon < 0) return fallbackVal;
  return payload.substring(colon + 1).toFloat();
}

bool trichBool(const String &payload, const char *key, bool fallbackVal) {
  String pat = "\"" + String(key) + "\"";
  int idx = payload.indexOf(pat);
  if (idx < 0) return fallbackVal;
  int colon = payload.indexOf(':', idx + pat.length());
  if (colon < 0) return fallbackVal;
  String rest = payload.substring(colon + 1);
  rest.trim();
  rest.toLowerCase();
  if (rest.startsWith("true") || rest.startsWith("1") || rest.startsWith("\"open\"") || rest.startsWith("\"on\"")) {
    return true;
  }
  if (rest.startsWith("false") || rest.startsWith("0") || rest.startsWith("\"close\"") || rest.startsWith("\"closed\"") || rest.startsWith("\"off\"")) {
    return false;
  }
  return fallbackVal;
}

void trichChuoi(const String &payload, const char *key, char *out, size_t len) {
  String pat = "\"" + String(key) + "\"";
  int idx = payload.indexOf(pat);
  if (idx < 0) return;
  int colon = payload.indexOf(':', idx + pat.length());
  if (colon < 0) return;
  int q1 = payload.indexOf('"', colon + 1);
  if (q1 < 0) return;
  int q2 = payload.indexOf('"', q1 + 1);
  if (q2 <= q1) return;
  String val = payload.substring(q1 + 1, q2);
  val.toUpperCase();
  strlcpy(out, val.c_str(), len);
}

void trichChuoiGiuNguyen(const String &payload, const char *key, String &out) {
  String pat = "\"" + String(key) + "\"";
  int idx = payload.indexOf(pat);
  if (idx < 0) { out = ""; return; }
  int colon = payload.indexOf(':', idx + pat.length());
  if (colon < 0) { out = ""; return; }
  int q1 = payload.indexOf('"', colon + 1);
  if (q1 < 0) { out = ""; return; }
  int q2 = payload.indexOf('"', q1 + 1);
  if (q2 <= q1) { out = ""; return; }
  out = payload.substring(q1 + 1, q2);
  out.trim();
}

void trichCmdId(const String &payload, char *out, size_t len) {
  String pat = "\"cmdId\"";
  int idx = payload.indexOf(pat);
  if (idx < 0) { out[0] = '\0'; return; }
  int colon = payload.indexOf(':', idx + pat.length());
  if (colon < 0) { out[0] = '\0'; return; }
  int q1 = payload.indexOf('"', colon + 1);
  if (q1 < 0) { out[0] = '\0'; return; }
  int q2 = payload.indexOf('"', q1 + 1);
  if (q2 <= q1) { out[0] = '\0'; return; }
  String val = payload.substring(q1 + 1, q2);
  strlcpy(out, val.c_str(), len);
}

void thucThiHttpOtaNeuCo() {
  if (!httpOtaPending) return;
  httpOtaPending = false;

  String ver = httpOtaVersion;
  String url = httpOtaUrl;
  Serial.printf("[HTTP-OTA] Bat dau tai %s tu: %s\n", ver.c_str(), url.c_str());

  if (WiFi.status() != WL_CONNECTED || url.length() == 0) {
    Serial.println("[HTTP-OTA] Thieu Wi-Fi STA hoac URL rong");
    return;
  }

  WiFiClient httpClient;
  HTTPClient http;
  http.setTimeout(15000);
  http.setFollowRedirects(HTTPC_STRICT_FOLLOW_REDIRECTS);
  if (!http.begin(httpClient, url)) {
    Serial.println("[HTTP-OTA] Khong mo duoc ket noi HTTP");
    return;
  }

  int httpCode = http.GET();
  if (httpCode != HTTP_CODE_OK) {
    Serial.printf("[HTTP-OTA] Loi HTTP code: %d\n", httpCode);
    http.end();
    return;
  }

  int contentLength = http.getSize();
  if (contentLength <= 0) {
    Serial.println("[HTTP-OTA] Kich thuoc file khong hop le");
    http.end();
    return;
  }

  if (!Update.begin(contentLength)) {
    Serial.println("[HTTP-OTA] Khong du bo nho phan vung Update.begin()");
    http.end();
    return;
  }

  WiFiClient* stream = http.getStreamPtr();
  size_t written = Update.writeStream(*stream);
  if (written != (size_t)contentLength) {
    Serial.printf("[HTTP-OTA] Ghi thieu byte: %u / %d\n", (unsigned)written, contentLength);
    Update.abort();
    http.end();
    return;
  }

  if (!Update.end()) {
    Serial.printf("[HTTP-OTA] Update.end() loi: %s\n", Update.errorString());
    http.end();
    return;
  }

  if (!Update.isFinished()) {
    Serial.println("[HTTP-OTA] OTA chua hoan tat");
    http.end();
    return;
  }

  http.end();
  Serial.printf("[HTTP-OTA] Cap nhat %s thanh cong! Dang khoi dong lai ESP32-S3...\n", ver.c_str());
  delay(400);
  ESP.restart();
}

void onMqttMessage(char *topic, byte *payload, unsigned int length) {
  String msg;
  msg.reserve(length + 1);
  for (unsigned int i = 0; i < length; i++) msg += (char)payload[i];
  msg.trim();

  Serial.printf("[MQTT RX] %s -> %s\n", topic, msg.c_str());

  if (strcmp(topic, TOPIC_OTA_BCAST) == 0) {
    String url;
    String ver;
    trichChuoiGiuNguyen(msg, "url", url);
    trichChuoiGiuNguyen(msg, "version", ver);
    if (url.length() > 0) {
      httpOtaUrl = url;
      httpOtaVersion = ver;
      httpOtaPending = true;
    }
    return;
  }

  char modeBuf[10];
  strlcpy(modeBuf, coGoi ? lastPkt.mode : "AUTO", sizeof(modeBuf));
  bool roofVal = coGoi ? lastPkt.roof : false;
  bool pumpVal = coGoi ? lastPkt.pump : false;
  int soilThr = (coGoi && lastPkt.soilThreshold > 0) ? lastPkt.soilThreshold : 40;
  float tempThr = (coGoi && lastPkt.tempThreshold > 0) ? lastPkt.tempThreshold : 32.0f;

  if (strcmp(topic, TOPIC_CONFIG) == 0) {
    soilThr = trichSoNguyen(msg, "soilThreshold", soilThr);
    tempThr = trichSoThuc(msg, "tempThreshold", tempThr);
    trichChuoi(msg, "mode", modeBuf, sizeof(modeBuf));
    guiLenh(modeBuf, roofVal, pumpVal, soilThr, tempThr, nullptr);
    return;
  }

  if (strcmp(topic, TOPIC_COMMAND) == 0) {
    trichCmdId(msg, lastMqttCmdId, sizeof(lastMqttCmdId));
    String lower = msg;
    lower.toLowerCase();
    if (lower == "auto") {
      strlcpy(modeBuf, "AUTO", sizeof(modeBuf));
    } else if (lower == "manual") {
      strlcpy(modeBuf, "MANUAL", sizeof(modeBuf));
    } else if (lower == "pump_on") {
      strlcpy(modeBuf, "MANUAL", sizeof(modeBuf));
      pumpVal = true;
    } else if (lower == "pump_off") {
      strlcpy(modeBuf, "MANUAL", sizeof(modeBuf));
      pumpVal = false;
    } else if (lower == "roof_open") {
      strlcpy(modeBuf, "MANUAL", sizeof(modeBuf));
      roofVal = true;
    } else if (lower == "roof_close") {
      strlcpy(modeBuf, "MANUAL", sizeof(modeBuf));
      roofVal = false;
    } else {
      trichChuoi(msg, "mode", modeBuf, sizeof(modeBuf));
      roofVal = trichBool(msg, "roof", roofVal);
      pumpVal = trichBool(msg, "pump", pumpVal);
      soilThr = trichSoNguyen(msg, "soilThreshold", soilThr);
      tempThr = trichSoThuc(msg, "tempThreshold", tempThr);
    }
    guiLenh(modeBuf, roofVal, pumpVal, soilThr, tempThr, lastMqttCmdId);
  }
}

void cauHinhMqttTls() {
#if ALLOW_INSECURE_TLS
  tlsClient.setInsecure();
#else
  tlsClient.setCACert(CA_CERT);
#endif
  tlsClient.setTimeout(8);
  mqttClient.setServer(MQTT_HOST, MQTT_PORT);
  mqttClient.setKeepAlive(30);
  mqttClient.setSocketTimeout(8);
  mqttClient.setBufferSize(1024);
  mqttClient.setCallback(onMqttMessage);
}

void duyTriMqtt() {
  if (WiFi.status() != WL_CONNECTED) return;
  if (mqttClient.connected()) {
    mqttClient.loop();
    return;
  }

  unsigned long now = millis();
  if (now - lastMqttRetryMs < 4000) return;
  lastMqttRetryMs = now;

  Serial.printf("[MQTT] Dang ket noi TLS toi %s:%d...\n", MQTT_HOST, MQTT_PORT);
  char statusPayload[120];
  snprintf(statusPayload, sizeof(statusPayload),
           "{\"online\":true,\"node\":\"node-a\",\"fw\":\"%s\"}", FW_VERSION_STR);
  if (mqttClient.connect(MQTT_CLIENT_ID, MQTT_USER, MQTT_PASS, TOPIC_STATUS, 0, true, "{\"online\":false}")) {
    Serial.printf("[MQTT] Ket noi TLS thanh cong! (FW=%s)\n", FW_VERSION_STR);
    mqttClient.subscribe(TOPIC_COMMAND);
    mqttClient.subscribe(TOPIC_CONFIG);
    mqttClient.subscribe(TOPIC_OTA_BCAST);
    mqttClient.publish(TOPIC_STATUS, statusPayload, true);
  } else {
    Serial.printf("[MQTT] Ket noi that bai, state=%d\n", mqttClient.state());
  }
}

void dayDuLieuLenMqtt(const EspNowPacket &p) {
  if (!mqttClient.connected()) return;

  char payload[360];
  snprintf(payload, sizeof(payload),
           "{\"temp\":%.1f,\"hum\":%.1f,\"soil\":%d,\"rain\":%s,\"tank\":%s,\"pump\":%s,\"roof\":%s,\"mode\":\"%s\",\"soilThreshold\":%d,\"tempThreshold\":%.1f,\"channel\":%u,\"fw\":\"%s\"}",
           p.temp, p.hum, p.soil,
           p.weather ? "true" : "false",
           p.tank ? "true" : "false",
           p.pump ? "true" : "false",
           p.roof ? "true" : "false",
           p.mode,
           p.soilThreshold,
           p.tempThreshold,
           (unsigned int)kenhHoatDong,
           FW_VERSION_STR);

  mqttClient.publish(TOPIC_TELEMETRY, payload, false);

  if (!p.tank && !canhBaoHetNuocDaGui) {
    canhBaoHetNuocDaGui = true;
    mqttClient.publish(TOPIC_ALERT, "{\"alert\":\"TANK_EMPTY\",\"message\":\"Bon het nuoc, da khoa bom\"}", false);
  } else if (p.tank) {
    canhBaoHetNuocDaGui = false;
  }
}

void guiAckLenMqtt(const char *cmdId, bool ok, const EspNowPacket &p) {
  if (!mqttClient.connected() || !cmdId || cmdId[0] == '\0') return;
  char ackPayload[240];
  snprintf(ackPayload, sizeof(ackPayload),
           "{\"cmdId\":\"%s\",\"ok\":%s,\"mode\":\"%s\",\"pump\":%s,\"roof\":%s}",
           cmdId,
           ok ? "true" : "false",
           p.mode,
           p.pump ? "true" : "false",
           p.roof ? "true" : "false");
  mqttClient.publish(TOPIC_ACK, ackPayload, false);
}

// ================== TRANG WEB NHAP WI-FI CHO NGUOI DUNG ==================
const char PORTAL_HTML[] PROGMEM = R"rawliteral(
<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Cai dat Wi-Fi Gateway</title>
<style>
body{font-family:Arial,sans-serif;max-width:480px;margin:24px auto;padding:0 16px;background:#f3f4f6;color:#111827}
.card{background:#fff;border-radius:10px;padding:18px;box-shadow:0 2px 8px rgba(0,0,0,.07)}
label{display:block;margin-top:12px;font-weight:bold;font-size:14px}
input{width:100%;box-sizing:border-box;padding:10px;margin-top:6px;border:1px solid #cbd5e1;border-radius:8px}
button{margin-top:14px;padding:10px 14px;border:0;border-radius:8px;font-weight:bold;cursor:pointer}
.btn-save{background:#059669;color:#fff;width:100%}
.btn-clear{background:#e5e7eb;color:#111827;width:100%;margin-top:8px}
.info{background:#f9fafb;border:1px solid #e5e7eb;border-radius:8px;padding:10px;font-size:13px;margin-bottom:12px}
</style>
</head>
<body>
<div class="card">
<h2>Cau hinh Wi-Fi cho Gateway</h2>
<div class="info" id="statusBox">Dang tai trang thai...</div>
<form method="POST" action="/save">
<label>Ten Wi-Fi nha nguoi dung (SSID)</label>
<input type="text" name="ssid" id="ssidInput" required placeholder="Nhap ten Wi-Fi">
<label>Mat khau Wi-Fi</label>
<input type="password" name="pass" id="passInput" placeholder="De trong neu Wi-Fi khong mat khau">
<button class="btn-save" type="submit">Luu & Ket noi Wi-Fi</button>
</form>
<form method="POST" action="/clear">
<button class="btn-clear" type="submit">Xoa Wi-Fi da luu (ve che do cai dat)</button>
</form>
</div>
<script>
fetch('/status').then(r => r.json()).then(d => {
document.getElementById('statusBox').innerHTML =
'Trang thai STA: <b>' + (d.staConnected ? ('Da ket noi (' + d.staIp + ')') : 'Chua ket noi') + '</b><br>' +
'Kenh Wi-Fi / ESP-NOW: <b>' + d.channel + '</b><br>' +
'MQTT TLS: <b>' + (d.mqttConnected ? 'Da ket noi' : 'Chua ket noi') + '</b><br>' +
'Wi-Fi da luu: <b>' + (d.savedSsid || 'Chua co') + '</b>';
if (d.savedSsid) document.getElementById('ssidInput').value = d.savedSsid;
});
</script>
</body>
</html>
)rawliteral";

void handleRoot() {
  server.send(200, "text/html; charset=utf-8", PORTAL_HTML);
}

void handleStatus() {
  String json = "{";
  json += "\"staConnected\":" + String(WiFi.status() == WL_CONNECTED ? "true" : "false") + ",";
  json += "\"staIp\":\"" + (WiFi.status() == WL_CONNECTED ? WiFi.localIP().toString() : String("")) + "\",";
  json += "\"channel\":" + String(kenhHoatDong) + ",";
  json += "\"mqttConnected\":" + String(mqttClient.connected() ? "true" : "false") + ",";
  json += "\"savedSsid\":\"" + savedSsid + "\"";
  json += "}";
  server.send(200, "application/json", json);
}

void handleSave() {
  String newSsid = server.arg("ssid");
  String newPass = server.arg("pass");
  newSsid.trim();

  if (newSsid.length() == 0) {
    server.send(400, "text/plain; charset=utf-8", "Ten Wi-Fi khong duoc de trong");
    return;
  }

  prefs.putString("ssid", newSsid);
  prefs.putString("pass", newPass);
  savedSsid = newSsid;
  savedPass = newPass;

  server.send(200, "text/html; charset=utf-8",
              "<h3>Da luu Wi-Fi! Gateway dang ket noi va dong bo kenh ESP-NOW...</h3><p><a href='/'>Quay lai</a></p>");

  delay(300);
  WiFi.begin(savedSsid.c_str(), savedPass.c_str());
  unsigned long startMs = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - startMs < 12000) {
    delay(250);
  }
  staConnected = (WiFi.status() == WL_CONNECTED);
  dongBoKenhVoiWiFi();
  Serial.printf("[WIFI] Sau khi luu -> sta=%s | IP=%s | kenh=%u\n",
                staConnected ? "OK" : "CHUA VAO",
                staConnected ? WiFi.localIP().toString().c_str() : "-",
                kenhHoatDong);
}

void handleClear() {
  prefs.remove("ssid");
  prefs.remove("pass");
  savedSsid = "";
  savedPass = "";
  staConnected = false;
  WiFi.disconnect();
  WiFi.softAP(AP_SETUP_SSID, AP_SETUP_PASS, AP_KENH_MAC_DINH, false, 4);
  apActive = true;
  dongBoKenhVoiWiFi();
  server.send(200, "text/html; charset=utf-8",
              "<h3>Da xoa Wi-Fi da luu. Hay ket noi AP cai dat de nhap lai.</h3><p><a href='/'>Quay lai</a></p>");
}

void khoiTaoMangVaOTA() {
  prefs.begin("gw_cfg", false);
  savedSsid = prefs.getString("ssid", "");
  savedPass = prefs.getString("pass", "");

  WiFi.mode(WIFI_AP_STA);
  WiFi.setSleep(false);

  WiFi.softAP(AP_SETUP_SSID, AP_SETUP_PASS, AP_KENH_MAC_DINH, false, 4);
  apActive = true;

  if (savedSsid.length() > 0) {
    WiFi.begin(savedSsid.c_str(), savedPass.c_str());
    Serial.printf("[WIFI] Thu ket noi Wi-Fi da luu '%s'...\n", savedSsid.c_str());
    unsigned long startMs = millis();
    while (WiFi.status() != WL_CONNECTED && millis() - startMs < 12000) {
      delay(250);
    }
    staConnected = (WiFi.status() == WL_CONNECTED);
    if (staConnected) {
      Serial.printf("[WIFI] Da ket noi router! IP: %s | Kenh: %d\n",
                    WiFi.localIP().toString().c_str(), WiFi.channel());
    } else {
      Serial.println("[WIFI] Khong ket noi duoc router -> giu AP de nguoi dung nhap lai Wi-Fi.");
    }
  } else {
    Serial.printf("[WIFI] Chua co Wi-Fi luu -> ket noi AP '%s' roi vao 192.168.4.1\n", AP_SETUP_SSID);
  }

  dongBoKenhVoiWiFi();

  server.on("/", HTTP_GET, handleRoot);
  server.on("/status", HTTP_GET, handleStatus);
  server.on("/save", HTTP_POST, handleSave);
  server.on("/clear", HTTP_POST, handleClear);
  server.begin();

  ArduinoOTA.setHostname(OTA_HOSTNAME);
  if (strlen(OTA_PASSWORD) > 0) ArduinoOTA.setPassword(OTA_PASSWORD);
  ArduinoOTA.onStart([]() { Serial.println("\n[OTA] Bat dau cap nhat..."); });
  ArduinoOTA.onEnd([]() { Serial.println("\n[OTA] Hoan tat!"); });
  ArduinoOTA.onError([](ota_error_t err) { Serial.printf("\n[OTA] Loi %u\n", err); });
  ArduinoOTA.begin();
  otaReady = true;
}

// ================== ESP-NOW ==================
bool khacNhau(const EspNowPacket &a, const EspNowPacket &b) {
  return fabsf(a.temp - b.temp) >= 0.5f || fabsf(a.hum - b.hum) >= 2.0f ||
         abs(a.soil - b.soil) >= 1 || a.weather != b.weather || a.tank != b.tank ||
         a.pump != b.pump || a.roof != b.roof || strcmp(a.mode, b.mode) != 0 ||
         a.soilThreshold != b.soilThreshold || fabsf(a.tempThreshold - b.tempThreshold) >= 0.1f;
}

void inTelemetry(const EspNowPacket &p) {
  Serial.printf("[RX %s ch=%u] Nhiet %.1fC | Am KK %.0f%% | Dat %d%% | Mua %s | Bon %s | Mode %s | Mai %s | Bom %s\n",
                FW_VERSION_STR, kenhHoatDong, p.temp, p.hum, p.soil,
                p.weather ? "CO" : "KHONG",
                p.tank ? "CO NUOC" : "HET NUOC",
                p.mode, p.roof ? "MO" : "DONG", p.pump ? "BAT" : "TAT");
}

void guiBeaconKenh() {
  dongBoKenhVoiWiFi();
  EspNowPacket b = {};
  b.msgType = 1;
  strlcpy(b.cmdId, "beacon", sizeof(b.cmdId));
  strlcpy(b.mode, coGoi ? lastPkt.mode : "AUTO", sizeof(b.mode));
  b.soilThreshold = (coGoi && lastPkt.soilThreshold > 0) ? lastPkt.soilThreshold : 40;
  b.tempThreshold = (coGoi && lastPkt.tempThreshold > 0) ? lastPkt.tempThreshold : 32.0f;
  b.tank = true;
  b.ok = true;

  uint8_t target[6];
  if (memcmp(nodeAMac, "\xFF\xFF\xFF\xFF\xFF\xFF", 6) == 0) memset(target, 0xFF, 6);
  else memcpy(target, nodeAMac, 6);

  damBaoPeer(target, kenhHoatDong);
  esp_now_send(target, (uint8_t *)&b, sizeof(b));
}

void onDataRecv(const uint8_t *mac, const uint8_t *data, int len) {
  if (len != sizeof(EspNowPacket)) return;
  RxItem it;
  memcpy(it.mac, mac, 6);
  memcpy(&it.pkt, data, sizeof(EspNowPacket));
  if (it.pkt.msgType != 1) return;
  it.pkt.cmdId[sizeof(it.pkt.cmdId) - 1] = 0;
  it.pkt.mode[sizeof(it.pkt.mode) - 1] = 0;
  xQueueSend(rxQueue, &it, 0);
}

void guiPending() {
  dongBoKenhVoiWiFi();
  pending.tries++;
  pending.sentAt = millis();
  esp_err_t r = esp_now_send(nodeAMac, (uint8_t *)&pending.cmd, sizeof(EspNowPacket));
  Serial.printf("[TX ch=%u] %s lan %d/%d: mode=%s mai=%d bom=%d%s\n",
                kenhHoatDong, pending.cmd.cmdId, pending.tries, MAX_THU_LAI,
                pending.cmd.mode, pending.cmd.roof, pending.cmd.pump,
                r == ESP_OK ? "" : " (esp_now_send LOI)");
}

void guiLenh(const char *mode, bool roof, bool pump, int soilThr, float tempThr, const char *externalCmdId) {
  if (pending.active) Serial.println("[TX] Lenh cu chua ACK -> bi thay bang lenh moi");
  EspNowPacket c = {};
  c.msgType = 2;
  strlcpy(c.mode, mode, sizeof(c.mode));
  c.roof = roof;
  c.pump = pump;
  c.soilThreshold = soilThr;
  c.tempThreshold = tempThr;
  if (externalCmdId && externalCmdId[0] != '\0') {
    strlcpy(c.cmdId, externalCmdId, sizeof(c.cmdId));
  } else {
    snprintf(c.cmdId, sizeof(c.cmdId), "gw_%lu", (unsigned long)++cmdCounter);
  }
  c.ok = true;

  pending.cmd = c;
  pending.active = true;
  pending.tries = 0;
  guiPending();
}

struct Nen { bool roof, pump; int soil; float temp; char mode[10]; };
Nen layNen() {
  Nen n;
  n.roof = coGoi ? lastPkt.roof : false;
  n.pump = coGoi ? lastPkt.pump : false;
  n.soil = (coGoi && lastPkt.soilThreshold > 0) ? lastPkt.soilThreshold : 40;
  n.temp = (coGoi && lastPkt.tempThreshold > 0) ? lastPkt.tempThreshold : 32.0f;
  strlcpy(n.mode, coGoi ? lastPkt.mode : "AUTO", sizeof(n.mode));
  return n;
}

void xuLyGoiTin(const RxItem &it) {
  if (memcmp(it.mac, nodeAMac, 6) != 0) {
#if AUTO_HOC_MAC
    Serial.print("[MAC] Cap nhat MAC Node A -> ");
    inMac(it.mac);
    Serial.println();
    if (esp_now_is_peer_exist(nodeAMac)) esp_now_del_peer(nodeAMac);
    memcpy(nodeAMac, it.mac, 6);
    damBaoPeer(nodeAMac, kenhHoatDong);
#else
    return;
#endif
  }

  const EspNowPacket &p = it.pkt;
  lastRxMs = millis();
  if (!nodeOnline) {
    nodeOnline = true;
    Serial.printf("[NODE A] DA KET NOI tren kenh %u\n", kenhHoatDong);
  }

  if (p.cmdId[0] != '\0' && pending.active && strcmp(p.cmdId, pending.cmd.cmdId) == 0) {
    pending.active = false;
    Serial.printf("[ACK] %s -> Node A %s sau %lums\n", p.cmdId,
                  p.ok ? "THUC HIEN XONG" : "TU CHOI", millis() - pending.sentAt);
    guiAckLenMqtt(p.cmdId, p.ok, p);
  }

  lastPkt = p;
  lastPkt.cmdId[0] = '\0';
  coGoi = true;

  dayDuLieuLenMqtt(lastPkt);

  if (khacNhau(lastPkt, lastPrinted) || millis() - lastPrintMs >= CHU_KY_IN_TRANG_THAI) {
    inTelemetry(lastPkt);
    lastPrinted = lastPkt;
    lastPrintMs = millis();
  }
}

void xuLyLenhSerial(const char *s) {
  Nen n = layNen();
  switch (tolower(s[0])) {
    case 'm': guiLenh("MANUAL", n.roof, n.pump, n.soil, n.temp); break;
    case 'a': guiLenh("AUTO", n.roof, n.pump, n.soil, n.temp); break;
    case 'r': guiLenh("MANUAL", !n.roof, n.pump, n.soil, n.temp); break;
    case 'p': guiLenh("MANUAL", n.roof, !n.pump, n.soil, n.temp); break;
    case 't': {
      float v = atof(s + 1);
      if (v >= 10 && v <= 60) guiLenh(n.mode, n.roof, n.pump, n.soil, v);
      break;
    }
    case 'd': {
      int v = atoi(s + 1);
      if (v >= 1 && v <= 100) guiLenh(n.mode, n.roof, n.pump, v, n.temp);
      break;
    }
    case 's':
      Serial.printf("[STATUS] FW=%s | STA=%s (%s) | kenh=%u | MQTT=%s | Node A=%s\n",
                    FW_VERSION_STR,
                    WiFi.status() == WL_CONNECTED ? "CONNECTED" : "DISCONNECTED",
                    WiFi.status() == WL_CONNECTED ? WiFi.localIP().toString().c_str() : "-",
                    kenhHoatDong,
                    mqttClient.connected() ? "CONNECTED" : "DISCONNECTED",
                    nodeOnline ? "ONLINE" : "OFFLINE");
      break;
    default: break;
  }
}

void docSerial() {
  static char buf[16];
  static uint8_t n = 0;
  static unsigned long lastCharMs = 0;
  while (Serial.available()) {
    char c = Serial.read();
    lastCharMs = millis();
    if (c == '\n' || c == '\r') {
      if (n) { buf[n] = 0; xuLyLenhSerial(buf); n = 0; }
    } else if (n < sizeof(buf) - 1) {
      buf[n++] = c;
    }
  }
  if (n && millis() - lastCharMs > 300) { buf[n] = 0; xuLyLenhSerial(buf); n = 0; }
}

void setup() {
  Serial.begin(115200);
  delay(300);
  rxQueue = xQueueCreate(8, sizeof(RxItem));

  Serial.printf("[GATEWAY S3] Khoi dong firmware %s...\n", FW_VERSION_STR);
  khoiTaoMangVaOTA();
  cauHinhMqttTls();

  Serial.print("[GATEWAY S3] MAC: ");
  Serial.println(WiFi.macAddress());

  if (esp_now_init() != ESP_OK) {
    Serial.println("[GATEWAY S3] LOI khoi tao ESP-NOW!");
    return;
  }
  esp_now_register_recv_cb(onDataRecv);
  damBaoPeer(nodeAMac, kenhHoatDong);
  guiBeaconKenh();
}

void loop() {
  server.handleClient();
  if (otaReady) ArduinoOTA.handle();
  duyTriMqtt();
  thucThiHttpOtaNeuCo();

  if (WiFi.status() == WL_CONNECTED && (uint8_t)WiFi.channel() != kenhHoatDong) {
    dongBoKenhVoiWiFi();
  }

  if (millis() - lastBeaconMs >= CHU_KY_QUANG_BA_KENH) {
    lastBeaconMs = millis();
    guiBeaconKenh();
  }

  RxItem it;
  while (xQueueReceive(rxQueue, &it, 0) == pdTRUE) xuLyGoiTin(it);

  if (pending.active && millis() - pending.sentAt >= THOI_GIAN_CHO_ACK) {
    if (pending.tries >= MAX_THU_LAI) {
      Serial.printf("[ACK] %s THAT BAI sau %d lan gui\n", pending.cmd.cmdId, pending.tries);
      pending.active = false;
    } else {
      guiPending();
    }
  }

  if (nodeOnline && millis() - lastRxMs > NODE_MAT_KET_NOI_MS) {
    nodeOnline = false;
    Serial.println("[NODE A] MAT KET NOI");
  }

  docSerial();
  delay(5);
}