#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <DHT.h>

// ================== CAM BIEN VA LED ==================
#define DHT_PIN 15
#define DHT_TYPE DHT22
#define LED_PIN 2

DHT dht(DHT_PIN, DHT_TYPE);

// ================== WIFI WOKWI ==================
const char* ssid = "Wokwi-GUEST";
const char* password = "";

// ================== MQTT BROKER (JAVA MiniBroker) ==================
// >>> SUA 2 DONG NAY theo ngrok (hoac "host.wokwi.internal", 1883 neu dung Wokwi Private Gateway)
const char* mqtt_server = "host.wokwi.internal";
// const char* mqtt_server = "26.137.208.58";
const uint16_t mqtt_port = 1883;

// Topic PUB: ESP32 gui du lieu
const char* topic_data = "esp32/dht22/data";

// Topic SUB: ESP32 nhan nguong nhiet do
const char* topic_threshold = "esp32/threshold/set";

WiFiClient espClient;
PubSubClient mqttClient(espClient);

// Nguong nhiet do mac dinh
float temperatureThreshold = 30.0;

// Thoi gian gui du lieu
unsigned long lastPublish = 0;
const unsigned long publishInterval = 2000;
bool forcePublish = false;

// Thu ket noi lai MQTT (khong chan chuong trinh)
unsigned long lastReconnectTry = 0;
bool reconnectTried = false;
const unsigned long reconnectInterval = 5000;

// ================== WIFI ==================
void setupWiFi() {
    Serial.println();
    Serial.print("Dang ket noi WiFi");

    WiFi.begin(ssid, password, 6);

    while (WiFi.status() != WL_CONNECTED) {
        delay(500);
        Serial.print(".");
    }

    Serial.println();
    Serial.println("Da ket noi WiFi!");
    Serial.print("IP: ");
    Serial.println(WiFi.localIP());
}

bool parseStrictFloat(const String& raw, float& out) {
    String s = raw;
    s.trim();
    bool hasDigit = false, hasDot = false;
    if (s.length() == 0) return false;
    for (unsigned int i = 0; i < s.length(); i++) {
        char c = s[i];
        if (i == 0 && (c == '-' || c == '+')) continue;
        if (c == '.' && !hasDot) { hasDot = true; continue; }
        if (c >= '0' && c <= '9') { hasDigit = true; continue; }
        return false;
    }
    if (!hasDigit) return false;
    out = s.toFloat();
    return true;
}

// ================== NHAN DU LIEU MQTT ==================
void mqttCallback(char* topic, byte* payload, unsigned int length) {
    String message = "";

    for (unsigned int i = 0; i < length; i++) {
        message += (char)payload[i];
    }

    Serial.print("Nhan MQTT [");
    Serial.print(topic);
    Serial.print("]: ");
    Serial.println(message);

    if (String(topic) == topic_threshold) {
        float newThreshold = 0;

        if (parseStrictFloat(message, newThreshold) && newThreshold > -40 && newThreshold < 80) {
            temperatureThreshold = newThreshold;
            forcePublish = true;  // Cap nhat LED & PUB ngay lap tuc khong can cho du 2s

            Serial.print("Da cap nhat nguong nhiet do: ");
            Serial.println(temperatureThreshold);
        } else {
            Serial.println("Nguong nhiet do khong hop le!");
        }
    }
}

// ================== KET NOI MQTT (khong chan chuong trinh) ==================
void maintainMQTT() {
    if (mqttClient.connected()) {
        mqttClient.loop();
        return;
    }

    unsigned long now = millis();
    if (reconnectTried && now - lastReconnectTry < reconnectInterval) {
        return;  // chua den luc thu lai
    }
    reconnectTried = true;
    lastReconnectTry = now;

    Serial.print("Dang ket noi MQTT toi ");
    Serial.print(mqtt_server);
    Serial.print(":");
    Serial.print(mqtt_port);
    Serial.print(" ... ");

    String clientId = "ESP32-DHT22-";
    clientId += String((uint32_t)ESP.getEfuseMac(), HEX);

    if (mqttClient.connect(clientId.c_str())) {
        Serial.println("Thanh cong!");

        // Dang ky nhan lenh thay doi nguong
        mqttClient.subscribe(topic_threshold);

        Serial.print("Da SUB topic: ");
        Serial.println(topic_threshold);
    } else {
        Serial.print("That bai, ma loi = ");
        Serial.println(mqttClient.state());
    }
}

// ================== SETUP ==================
void setup() {
    Serial.begin(115200);

    pinMode(LED_PIN, OUTPUT);
    digitalWrite(LED_PIN, LOW);

    dht.begin();

    Serial.println("ESP32 DHT22 MQTT Started!");

    setupWiFi();

    // KIEM TRA DNS
    IPAddress brokerIP;

    Serial.println("\n===== KIEM TRA DNS =====");

    if (WiFi.hostByName(mqtt_server, brokerIP)) {
        Serial.print("DNS thanh cong! Broker IP: ");
        Serial.println(brokerIP);
    } else {
        Serial.println("DNS THAT BAI!");
    }

    mqttClient.setServer(mqtt_server, mqtt_port);
    mqttClient.setCallback(mqttCallback);
    mqttClient.setSocketTimeout(3);  // giay, tranh treo lau khi broker khong tra loi
}

// ================== LOOP ==================
void loop() {
    if (WiFi.status() != WL_CONNECTED) {
        setupWiFi();
    }

    maintainMQTT();

    unsigned long now = millis();

    if (forcePublish || now - lastPublish >= publishInterval) {
        forcePublish = false;
        lastPublish = now;

        float temperature = dht.readTemperature();
        float humidity = dht.readHumidity();

        if (isnan(temperature) || isnan(humidity)) {
            Serial.println("Loi doc cam bien DHT22!");
            return;
        }

        // Hien thi du lieu
        Serial.print("Nhiet do: ");
        Serial.print(temperature);
        Serial.println(" °C");

        Serial.print("Do am: ");
        Serial.print(humidity);
        Serial.println(" %");

        // Dieu khien LED theo nguong MQTT (bat khi nhiet do >= nguong canh bao)
        bool ledOn = temperature >= temperatureThreshold;
        if (ledOn) {
            digitalWrite(LED_PIN, HIGH);
            Serial.println("LED BAT");
        } else {
            digitalWrite(LED_PIN, LOW);
            Serial.println("LED TAT");
        }

        // Tao JSON gui len MQTT
        String payload = "{";
        payload += "\"temperature\":" + String(temperature, 1) + ",";
        payload += "\"humidity\":" + String(humidity, 1) + ",";
        payload += "\"threshold\":" + String(temperatureThreshold, 1) + ",";
        payload += "\"led\":" + String(ledOn ? "true" : "false");
        payload += "}";

        // PUB du lieu
        if (!mqttClient.connected()) {
            Serial.println("MQTT chua ket noi, bo qua PUB.");
        } else if (mqttClient.publish(topic_data, payload.c_str())) {
            Serial.println("Da PUB du lieu len MQTT!");
            Serial.println(payload);
        } else {
            Serial.println("PUB that bai!");
        }

        Serial.println("----------------------------");
    }
}
