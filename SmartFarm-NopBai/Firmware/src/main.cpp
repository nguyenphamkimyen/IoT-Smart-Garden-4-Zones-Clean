#include <Arduino.h>
#include <WiFi.h>
#include <esp_now.h>
#include <esp_wifi.h>
#include <ESP32Servo.h>
#include <DHT.h>
#include <Wire.h>
#include <LiquidCrystal_I2C.h>
#include <string.h>
#include "driver/gpio.h"

#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/timers.h>
#include <freertos/semphr.h>
#include <freertos/queue.h>

// ================== TUY CHON QUAN TRONG ==================
// 1 = luc khoi dong tu test relay (600ms) + servo (5 -> 45 -> 5 do). Khi nop/chay that nen de 0.
#define SELF_TEST 0

// 1 = khoi dong o AUTO, 0 = khoi dong o MANUAL
#define KHOI_DONG_AUTO 1

// 1 = in Serial moi khi trang thai chan 3 nut thay doi. Khi nop/chay that nen de 0.
#define DEBUG_IO 0

// Coi (buzzer): module active-LOW thi doi thanh LOW
#define BUZZER_ACTIVE_LEVEL HIGH

// Chan LCD: 1 = SDA 11 / SCL 12, 0 = SDA 45 / SCL 48
#define LCD_CHAN_MOI 0

// Relay module active-LOW thi doi thanh LOW
#define RELAY_ACTIVE_LEVEL HIGH

// ================== MAC & KENH GATEWAY ==================
uint8_t gatewayMac[] = {0xB8, 0x1F, 0x3F, 0xBB, 0xCE, 0xF0};
uint8_t kenhEspNow = 1;
const uint8_t KENH_TOI_DA = 13;
const unsigned long THOI_GIAN_MAT_KET_NOI = 8000;

// ================== CHAN GPIO (ESP32-S3 N16R8) ==================
#define RAIN_PIN 4
#define SOIL_AO 5
#define SERVO_PIN 17
#define RELAY_PIN 6
#define PHAO_PIN 40
#define DHT_PIN 13
#define BUZZER_PIN 8

#define BUTTON_MODE 1
#define BUTTON_ROOF 7
#define BUTTON_PUMP 2
#define BUTTON_ON LOW

#if LCD_CHAN_MOI
#define LCD_SDA 11
#define LCD_SCL 12
#else
#define LCD_SDA 45
#define LCD_SCL 48
#endif
#define LCD_ADDRESS 0x27

LiquidCrystal_I2C lcd(LCD_ADDRESS, 16, 2);
DHT dht(DHT_PIN, DHT11);

// ================== THONG SO ==================
#define NGUONG_MUA_VUA 1671
#define SOIL_KHO 2600
#define SOIL_UOT 1700
#define HYSTERESIS_DAT 15
#define THOI_GIAN_NGHI_BOM 3000

#define GOC_DONG 5
#define GOC_MO 90
#define TOC_DO_SERVO 40
#define BUOC_SERVO 1
#define SERVO_NGAT_SAU 500

#define SO_MAU 10
#define CHU_KY_DOC 1000
#define CHU_KY_DHT 2000
#define CHU_KY_LCD 3000
#define CHU_KY_ESPNOW 2000
#define CHU_KY_LOG 5000

#define BUZZER_ON BUZZER_ACTIVE_LEVEL
#define BUZZER_OFF (BUZZER_ACTIVE_LEVEL == HIGH ? LOW : HIGH)
#define RELAY_ON RELAY_ACTIVE_LEVEL
#define RELAY_OFF (RELAY_ACTIVE_LEVEL == HIGH ? LOW : HIGH)
#define DEBOUNCE 50
#define DEBOUNCE_PHAO 300
#define CHU_KY_COI 3000
#define THOI_GIAN_KEU 200

// ================== GOI TIN ESP-NOW ==================
typedef struct __attribute__((packed)) {
  uint8_t msgType; // 1 = Telemetry -> Gateway, 2 = Command -> Node A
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

// ================== TRANG THAI CHUNG ==================
struct TrangThai {
  float nhiet = 0;
  float doAmKK = 65.0f;
  int doAmDat = 0;
  bool mua = false;
  bool hetNuoc = false;
  bool bom = false;
  bool mai = false;
  bool tuDong = true;
  bool daDocNhiet = false;
  bool daDocDat = false;
  int nguongDat = 40;
  float nguongNhiet = 32.0f;
};
TrangThai tt;

SemaphoreHandle_t xMutex = NULL;
struct Lock {
  Lock() { xSemaphoreTake(xMutex, portMAX_DELAY); }
  ~Lock() { xSemaphoreGive(xMutex); }
};
TrangThai layTrangThai() { Lock l; return tt; }

// ================== BIEN CHI TASK CHINH DUNG ==================
Servo roofServo;
int gocHienTai = GOC_DONG;
int gocMucTieu = GOC_DONG;
unsigned long lanQuayServoCuoi = 0;
unsigned long thoiDiemDenDich = 0;
unsigned long lanDoiBomCuoi = 0;

bool nhietCao = false;
unsigned long lanDocCuoi = 0, lanDHTCuoi = 0, lanGuiCuoi = 0, lanLogCuoi = 0;
unsigned long lanKeuCoiCuoi = 0, thoiDiemBatDauKeu = 0;
bool coiDangKeu = false;
bool espNowReady = false;
volatile uint32_t loiGuiEspNow = 0;
volatile bool daNhanTuGateway = false;
volatile unsigned long lanNhanGatewayCuoi = 0;
volatile bool trangThaiTxCuoiOk = false;

struct Button { uint8_t pin; int lastReading; int stableState; unsigned long lastDebounce; };
Button nutMode = {BUTTON_MODE, HIGH, HIGH, 0};
Button nutRoof = {BUTTON_ROOF, HIGH, HIGH, 0};
Button nutPump = {BUTTON_PUMP, HIGH, HIGH, 0};

// ================== LCD & RTOS ==================
TaskHandle_t TaskChinhHandle = NULL;
TaskHandle_t TaskLCDHandle = NULL;
TimerHandle_t TimerLCD = NULL;
QueueHandle_t hangDoiLenh = NULL;

#define LCD_TIMER_BIT 0x01
#define LCD_PAGE1_BIT 0x02
#define LCD_PAGE2_BIT 0x04
#define LCD_PAGE3_BIT 0x08
#define LCD_PAGE4_BIT 0x10

volatile int trangLCD = 0;
char lcdCache[2][17] = {"", ""};

void yeuCauCapNhatLCD(uint32_t bit) {
  if (TaskLCDHandle) xTaskNotify(TaskLCDHandle, bit, eSetBits);
  if (TimerLCD) xTimerReset(TimerLCD, 0);
}

void hienThiDong(uint8_t dong, const char* s) {
  char buf[17];
  snprintf(buf, sizeof(buf), "%-16s", s);
  if (strcmp(buf, lcdCache[dong]) == 0) return;
  strcpy(lcdCache[dong], buf);
  lcd.setCursor(0, dong);
  lcd.print(buf);
}

void capNhatLCD() {
  TrangThai s = layTrangThai();
  char l0[20];
  const char* chuoiMua = s.mua ? "MUA: CO" : "MUA: KHONG";
  char chuoiNhiet[20];
  if (s.daDocNhiet) snprintf(chuoiNhiet, sizeof(chuoiNhiet), "T:%.0fC H:%.0f%%", s.nhiet, s.doAmKK);
  else strcpy(chuoiNhiet, "NHIET DO: --");

  switch (trangLCD) {
    case 0:
      hienThiDong(0, s.tuDong ? "CHE DO: AUTO" : "CHE DO: MANUAL");
      hienThiDong(1, s.hetNuoc ? "CAN THEM NUOC!" : chuoiMua);
      break;
    case 1:
      hienThiDong(0, chuoiNhiet);
      hienThiDong(1, chuoiMua);
      break;
    case 2:
      if (s.daDocDat) snprintf(l0, sizeof(l0), "DO AM DAT: %d%%", s.doAmDat);
      else strcpy(l0, "DO AM DAT: --%");
      hienThiDong(0, l0);
      hienThiDong(1, s.bom ? "MAY BOM: BAT" : "MAY BOM: TAT");
      break;
    default:
      hienThiDong(0, chuoiNhiet);
      hienThiDong(1, s.mai ? "MAI CHE: MO" : "MAI CHE: DONG");
      break;
  }
}

void callbackTimerLCD(TimerHandle_t) {
  if (TaskLCDHandle) xTaskNotify(TaskLCDHandle, LCD_TIMER_BIT, eSetBits);
}

void TaskLCD(void *) {
  uint32_t tb;
  capNhatLCD();
  for (;;) {
    if (xTaskNotifyWait(0, 0xFFFFFFFF, &tb, portMAX_DELAY) == pdTRUE) {
      if (tb & LCD_PAGE1_BIT) trangLCD = 0;
      else if (tb & LCD_PAGE2_BIT) trangLCD = 1;
      else if (tb & LCD_PAGE3_BIT) trangLCD = 2;
      else if (tb & LCD_PAGE4_BIT) trangLCD = 3;
      else if (tb & LCD_TIMER_BIT) trangLCD = (trangLCD + 1) % 4;
      capNhatLCD();
    }
  }
}

// ================== ESP-NOW & DO KENH ==================
void datKenhVaPeer(uint8_t kenh) {
  kenhEspNow = kenh;
  if (WiFi.status() != WL_CONNECTED) {
    esp_wifi_set_channel(kenhEspNow, WIFI_SECOND_CHAN_NONE);
  }
  if (!espNowReady) return;
  esp_now_peer_info_t peer = {};
  memcpy(peer.peer_addr, gatewayMac, 6);
  peer.channel = kenhEspNow;
  peer.encrypt = false;
  if (esp_now_is_peer_exist(gatewayMac)) {
    esp_now_mod_peer(&peer);
  } else {
    esp_now_add_peer(&peer);
  }
}

void guiDuLieuLenGateway(const char* ackCmdId = "", bool cmdOk = true) {
  if (!espNowReady) return;
  TrangThai s = layTrangThai();
  EspNowPacket pkt = {};
  pkt.msgType = 1;
  pkt.temp = s.nhiet;
  pkt.hum = s.doAmKK;
  pkt.soil = s.doAmDat;
  pkt.weather = s.mua;
  pkt.tank = !s.hetNuoc;
  pkt.pump = s.bom;
  pkt.roof = s.mai;
  strlcpy(pkt.mode, s.tuDong ? "AUTO" : "MANUAL", sizeof(pkt.mode));
  pkt.soilThreshold = s.nguongDat;
  pkt.tempThreshold = s.nguongNhiet;
  strlcpy(pkt.cmdId, ackCmdId, sizeof(pkt.cmdId));
  pkt.ok = cmdOk;
  esp_err_t err = esp_now_send(gatewayMac, (uint8_t*)&pkt, sizeof(pkt));
  if (err != ESP_OK) {
    loiGuiEspNow++;
  }
}

bool doKenhGateway(bool doNhanhKhiKhoiDong = false) {
  if (!espNowReady) return false;
  uint8_t kenhCu = kenhEspNow;
  unsigned long choMoiKenh = doNhanhKhiKhoiDong ? 45 : 80;

  Serial.printf("[SCAN] Bat dau do kenh ESP-NOW (1..%d)...\n", KENH_TOI_DA);
  for (uint8_t ch = 1; ch <= KENH_TOI_DA; ch++) {
    daNhanTuGateway = false;
    trangThaiTxCuoiOk = false;
    datKenhVaPeer(ch);
    guiDuLieuLenGateway();

    unsigned long t0 = millis();
    while (millis() - t0 < choMoiKenh) {
      if (daNhanTuGateway) {
        Serial.printf("[SCAN] Tim thay Gateway phan hoi tren KENH %d!\n", ch);
        lanNhanGatewayCuoi = millis();
        return true;
      }
      vTaskDelay(pdMS_TO_TICKS(5));
    }

    if (!doNhanhKhiKhoiDong && trangThaiTxCuoiOk) {
      Serial.printf("[SCAN] Goi ACK thanh cong tren KENH %d, khoa kenh nay.\n", ch);
      return true;
    }
  }

  datKenhVaPeer(kenhCu);
  Serial.printf("[SCAN] Chua tim thay phan hoi, giu kenh %d.\n", kenhEspNow);
  return false;
}

void onDataSent(const uint8_t *mac_addr, esp_now_send_status_t status) {
  (void)mac_addr;
  if (status == ESP_NOW_SEND_SUCCESS) {
    trangThaiTxCuoiOk = true;
  } else {
    trangThaiTxCuoiOk = false;
    loiGuiEspNow++;
  }
}

void onDataRecv(const uint8_t *mac, const uint8_t *data, int len) {
  (void)mac;
  if (len != sizeof(EspNowPacket)) return;
  EspNowPacket cmd;
  memcpy(&cmd, data, sizeof(cmd));
  daNhanTuGateway = true;
  lanNhanGatewayCuoi = millis();
  if (cmd.msgType != 2 || cmd.cmdId[0] == '\0') return;
  cmd.cmdId[sizeof(cmd.cmdId) - 1] = 0;
  cmd.mode[sizeof(cmd.mode) - 1] = 0;
  xQueueSend(hangDoiLenh, &cmd, 0);
}

// ================== DIEU KHIEN NGO RA ==================
void setPump(bool state, bool boQuaGianCach = false) {
  bool het;
  { Lock l; het = tt.hetNuoc; }
  if (state && het) {
    Serial.println("[BOM] CANH BAO: BON HET NUOC -> KHOA MAY BOM!");
    state = false;
    yeuCauCapNhatLCD(LCD_PAGE1_BIT);
  }

  bool cu;
  { Lock l; cu = tt.bom; }
  unsigned long now = millis();
  if (cu != state && !boQuaGianCach && (now - lanDoiBomCuoi < THOI_GIAN_NGHI_BOM)) {
    return;
  }

  digitalWrite(RELAY_PIN, state ? RELAY_ON : RELAY_OFF);
  { Lock l; tt.bom = state; }
  if (cu != state) {
    lanDoiBomCuoi = now;
    Serial.printf("[BOM] %s (GPIO%d = %d)\n", state ? "BAT" : "TAT", RELAY_PIN, state ? RELAY_ON : RELAY_OFF);
  }
}

void datMai(bool mo) {
  bool cu;
  { Lock l; cu = tt.mai; tt.mai = mo; }
  gocMucTieu = mo ? GOC_MO : GOC_DONG;
  if (cu != mo)
    Serial.printf("[MAI] %s (goc %d -> %d)\n", mo ? "MO" : "DONG", gocHienTai, gocMucTieu);
}

void capNhatServo() {
  unsigned long now = millis();
  if (gocHienTai != gocMucTieu) {
    if (!roofServo.attached()) {
      roofServo.attach(SERVO_PIN, 500, 2400);
      roofServo.write(gocHienTai);
    }
    if (now - lanQuayServoCuoi >= TOC_DO_SERVO) {
      lanQuayServoCuoi = now;
      gocHienTai += (gocHienTai < gocMucTieu) ? BUOC_SERVO : -BUOC_SERVO;
      roofServo.write(gocHienTai);
      if (gocHienTai == gocMucTieu) thoiDiemDenDich = now;
    }
    return;
  }
  if (roofServo.attached() && now - thoiDiemDenDich >= SERVO_NGAT_SAU) roofServo.detach();
}

void capNhatCoi() {
  bool het;
  { Lock l; het = tt.hetNuoc; }
  if (!het) {
    if (coiDangKeu) { digitalWrite(BUZZER_PIN, BUZZER_OFF); coiDangKeu = false; }
    return;
  }
  unsigned long now = millis();
  if (coiDangKeu) {
    if (now - thoiDiemBatDauKeu >= THOI_GIAN_KEU) { digitalWrite(BUZZER_PIN, BUZZER_OFF); coiDangKeu = false; }
  } else if (now - lanKeuCoiCuoi >= CHU_KY_COI) {
    digitalWrite(BUZZER_PIN, BUZZER_ON);
    coiDangKeu = true;
    thoiDiemBatDauKeu = lanKeuCoiCuoi = now;
  }
}

// ================== PHAO NUOC ==================
void kiemTraNuoc() {
  static bool daKhoiTao = false;
  static bool raw0 = false;
  static unsigned long tDoi = 0;

  bool raw = (digitalRead(PHAO_PIN) == LOW);
  if (!daKhoiTao) {
    raw0 = raw;
    tDoi = millis();
    daKhoiTao = true;
    return;
  }

  if (raw != raw0) { raw0 = raw; tDoi = millis(); }
  if (millis() - tDoi < DEBOUNCE_PHAO) return;

  bool cu;
  { Lock l; cu = tt.hetNuoc; if (cu != raw0) tt.hetNuoc = raw0; }
  if (cu == raw0) return;

  if (raw0) {
    Serial.println("[PHAO] CANH BAO: BON HET NUOC!");
    lanKeuCoiCuoi = millis() - CHU_KY_COI;
    setPump(false, true);
  } else {
    Serial.println("[PHAO] Da co nuoc tro lai");
  }
  yeuCauCapNhatLCD(LCD_PAGE1_BIT);
  guiDuLieuLenGateway();
}

// ================== NUT NHAN ==================
bool vuaNhanNut(Button &nut) {
  int reading = digitalRead(nut.pin);
  if (reading != nut.lastReading) { nut.lastDebounce = millis(); nut.lastReading = reading; }
  if (millis() - nut.lastDebounce >= DEBOUNCE && reading != nut.stableState) {
    nut.stableState = reading;
    return nut.stableState == BUTTON_ON;
  }
  return false;
}

void xuLyNutNhan() {
#if DEBUG_IO
  static int lm = -1, lr = -1, lp = -1;
  int m = digitalRead(BUTTON_MODE), r = digitalRead(BUTTON_ROOF), p = digitalRead(BUTTON_PUMP);
  if (m != lm || r != lr || p != lp) {
    lm = m; lr = r; lp = p;
    Serial.printf("[IO] MODE(GPIO%d)=%d MAI(GPIO%d)=%d BOM(GPIO%d)=%d (nhan = 0, nha = 1)\n",
                  BUTTON_MODE, m, BUTTON_ROOF, r, BUTTON_PUMP, p);
  }
#endif
  bool nMode = vuaNhanNut(nutMode);
  bool nRoof = vuaNhanNut(nutRoof);
  bool nPump = vuaNhanNut(nutPump);

  if (nMode) {
    bool a;
    { Lock l; tt.tuDong = !tt.tuDong; a = tt.tuDong; }
    Serial.println(a ? "[NUT MODE] -> AUTO" : "[NUT MODE] -> MANUAL");
    yeuCauCapNhatLCD(LCD_PAGE1_BIT);
    guiDuLieuLenGateway();
  }

  if (!nRoof && !nPump) return;
  TrangThai s = layTrangThai();
  if (s.tuDong) {
    Serial.println("[NUT] Dang o AUTO -> nut mai/bom bi khoa. Bam nut MODE sang MANUAL truoc.");
    return;
  }

  if (nRoof) {
    datMai(!s.mai);
    yeuCauCapNhatLCD(LCD_PAGE4_BIT);
    guiDuLieuLenGateway();
  }
  if (nPump) {
    setPump(!s.bom, true);
    yeuCauCapNhatLCD(LCD_PAGE3_BIT);
    guiDuLieuLenGateway();
  }
}

// ================== LENH TU GATEWAY ==================
void xuLyLenh(const EspNowPacket &cmd) {
  bool ok = true;
  bool tuDong = (strcmp(cmd.mode, "AUTO") == 0);
  {
    Lock l;
    tt.tuDong = tuDong;
    if (cmd.soilThreshold > 0) tt.nguongDat = constrain(cmd.soilThreshold, 5, 95);
    if (cmd.tempThreshold > 0) tt.nguongNhiet = constrain(cmd.tempThreshold, 15.0f, 55.0f);
  }
  Serial.printf("[LENH %s] mode=%s mai=%d bom=%d\n", cmd.cmdId, cmd.mode, cmd.roof, cmd.pump);

  if (!tuDong) {
    datMai(cmd.roof);
    bool het;
    { Lock l; het = tt.hetNuoc; }
    if (cmd.pump && het) { ok = false; setPump(false, true); }
    else setPump(cmd.pump, true);
  }
  yeuCauCapNhatLCD(LCD_PAGE1_BIT);
  guiDuLieuLenGateway(cmd.cmdId, ok);
}

// ================== CAM BIEN ==================
void docCamBien() {
  unsigned long now = millis();

  if (now - lanDocCuoi >= CHU_KY_DOC) {
    lanDocCuoi = now;
    long tongMua = 0, tongDat = 0;
    for (int i = 0; i < SO_MAU; i++) {
      tongMua += analogRead(RAIN_PIN);
      tongDat += analogRead(SOIL_AO);
    }
    int rainADC = tongMua / SO_MAU;
    int soilADC = tongDat / SO_MAU;
    int phanTram = constrain(map(soilADC, SOIL_KHO, SOIL_UOT, 0, 100), 0, 100);

    TrangThai s;
    {
      Lock l;
      tt.mua = (rainADC <= NGUONG_MUA_VUA);
      tt.doAmDat = phanTram;
      tt.daDocDat = true;
      s = tt;
    }

    if (s.tuDong) {
      if (s.hetNuoc) {
        if (s.bom) setPump(false, true);
      } else {
        int nguongTat = min(100, s.nguongDat + HYSTERESIS_DAT);
        if (!s.bom && phanTram < s.nguongDat) setPump(true);
        else if (s.bom && phanTram >= nguongTat) setPump(false);
      }
    }

    if (now - lanLogCuoi >= CHU_KY_LOG) {
      lanLogCuoi = now;
      uint32_t loiGui = loiGuiEspNow;
      Serial.printf("[CAM BIEN] Nhiet %.1fC | Hum %.0f%% | Dat %d%% (ADC %d) | Mua %s (ADC %d) | Ch %u | ErrTX %lu\n",
                    s.nhiet, s.doAmKK, phanTram, soilADC, s.mua ? "CO" : "KHONG", rainADC,
                    (unsigned int)kenhEspNow, (unsigned long)loiGui);
    }
  }

  if (now - lanDHTCuoi >= CHU_KY_DHT) {
    lanDHTCuoi = now;
    float t = dht.readTemperature();
    float h = dht.readHumidity();
    if (!isnan(t)) {
      Lock l;
      tt.nhiet = t;
      if (!isnan(h)) tt.doAmKK = h;
      tt.daDocNhiet = true;
      if (t >= tt.nguongNhiet) nhietCao = true;
      else if (t < tt.nguongNhiet - 1.0f) nhietCao = false;
    } else {
      Serial.println("[DHT] NaN -> kiem tra day/nguon DHT va chan GPIO");
    }
  }

  TrangThai s = layTrangThai();
  if (s.tuDong) {
    bool canMo = s.mua || nhietCao;
    if (canMo != s.mai) datMai(canMo);
  }
}

// ================== TASK CHINH ==================
void TaskChinh(void *) {
  EspNowPacket cmd;
  static unsigned long lanDoLaiKenh = 0;

  doKenhGateway(true);
  lanDoLaiKenh = millis();

  for (;;) {
    while (xQueueReceive(hangDoiLenh, &cmd, 0) == pdTRUE) xuLyLenh(cmd);
    xuLyNutNhan();
    kiemTraNuoc();
    docCamBien();
    capNhatServo();
    capNhatCoi();

    unsigned long now = millis();
    if (now - lanGuiCuoi >= CHU_KY_ESPNOW) {
      lanGuiCuoi = now;
      guiDuLieuLenGateway();
    }

    if (espNowReady && (now - lanDoLaiKenh >= THOI_GIAN_MAT_KET_NOI)) {
      bool daCoTinGanDay = daNhanTuGateway && ((now - lanNhanGatewayCuoi) < THOI_GIAN_MAT_KET_NOI);
      if (!daCoTinGanDay) {
        lanDoLaiKenh = now;
        doKenhGateway(false);
      }
    }

    vTaskDelay(pdMS_TO_TICKS(10));
  }
}

// ================== TU KIEM TRA PHAN CUNG ==================
#if SELF_TEST
void tuKiemTraPhanCung() {
  Serial.println("[TEST] Coi keu 300ms (GPIO8)");
  digitalWrite(BUZZER_PIN, BUZZER_ON); delay(300);
  digitalWrite(BUZZER_PIN, BUZZER_OFF); delay(300);
  Serial.println("[TEST] Relay ON 600ms (may bom se chay 0.6s)");
  digitalWrite(RELAY_PIN, RELAY_ON); delay(600);
  digitalWrite(RELAY_PIN, RELAY_OFF); delay(300);
  Serial.println("[TEST] Servo 5 -> 45 -> 5 do");
  roofServo.write(45); delay(900);
  roofServo.write(GOC_DONG); delay(900);
  Serial.println("[TEST] Xong.");
}
#endif

// ================== SETUP ==================
void setup() {
  Serial.begin(115200);
  xMutex = xSemaphoreCreateMutex();
  tt.tuDong = KHOI_DONG_AUTO;
  hangDoiLenh = xQueueCreate(4, sizeof(EspNowPacket));
  analogReadResolution(12);

  pinMode(RELAY_PIN, OUTPUT);
  digitalWrite(RELAY_PIN, RELAY_OFF);
  pinMode(BUZZER_PIN, OUTPUT);
  digitalWrite(BUZZER_PIN, BUZZER_OFF);
  pinMode(RAIN_PIN, INPUT);
  pinMode(SOIL_AO, INPUT);
  pinMode(PHAO_PIN, INPUT_PULLUP);

  uint8_t pins[3] = {BUTTON_MODE, BUTTON_ROOF, BUTTON_PUMP};
  for (int i = 0; i < 3; i++) {
    gpio_reset_pin((gpio_num_t)pins[i]);
    pinMode(pins[i], INPUT_PULLUP);
  }

  dht.begin();

  Wire.begin(LCD_SDA, LCD_SCL);
  Wire.setClock(100000);
  delay(100);
  lcd.init();
  lcd.backlight();
  lcd.clear();
  hienThiDong(0, "HE THONG TUOI CAY");
  hienThiDong(1, "DANG KHOI DONG");

  ESP32PWM::allocateTimer(0);
  ESP32PWM::allocateTimer(1);
  ESP32PWM::allocateTimer(2);
  ESP32PWM::allocateTimer(3);
  roofServo.setPeriodHertz(50);
  roofServo.attach(SERVO_PIN, 500, 2400);
  roofServo.write(GOC_DONG);
  thoiDiemDenDich = millis();

  WiFi.mode(WIFI_STA);
  WiFi.disconnect();
  esp_wifi_set_channel(kenhEspNow, WIFI_SECOND_CHAN_NONE);
  Serial.print("[NODE A] MAC: ");
  Serial.println(WiFi.macAddress());
  if (esp_now_init() == ESP_OK) {
    esp_now_register_send_cb(onDataSent);
    esp_now_register_recv_cb(onDataRecv);
    esp_now_peer_info_t peer = {};
    memcpy(peer.peer_addr, gatewayMac, 6);
    peer.channel = kenhEspNow;
    peer.encrypt = false;
    espNowReady = (esp_now_add_peer(&peer) == ESP_OK);
  }
  Serial.println(espNowReady ? "[ESP-NOW] San sang" : "[ESP-NOW] LOI khoi tao");

#if SELF_TEST
  tuKiemTraPhanCung();
#endif

  xTaskCreatePinnedToCore(TaskChinh, "TaskChinh", 8192, NULL, 2, &TaskChinhHandle, 1);
  xTaskCreatePinnedToCore(TaskLCD, "TaskLCD", 4096, NULL, 1, &TaskLCDHandle, 1);
  TimerLCD = xTimerCreate("TimerLCD", pdMS_TO_TICKS(CHU_KY_LCD), pdTRUE, NULL, callbackTimerLCD);
  if (TimerLCD) xTimerStart(TimerLCD, 0);
}

void loop() {
  vTaskDelete(NULL);
}