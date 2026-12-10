-- Schema MySQL cho he thong IoT MQTT (tuong thich MySQL 8.0+ va MariaDB 10.4+)
CREATE DATABASE IF NOT EXISTS iot_mqtt
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE iot_mqtt;

-- 1. Danh muc thiet bi / client MQTT (giam sat trang thai ONLINE / OFFLINE)
CREATE TABLE IF NOT EXISTS devices (
    client_id     VARCHAR(128) NOT NULL PRIMARY KEY,
    username      VARCHAR(64) NULL,
    status        ENUM('ONLINE', 'OFFLINE') NOT NULL DEFAULT 'ONLINE',
    first_seen_at DATETIME(3) NOT NULL,
    last_seen_at  DATETIME(3) NOT NULL,
    INDEX idx_devices_status_seen (status, last_seen_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. Du lieu cam bien da chuan hoa (dung cho bieu do, thong ke, bao cao)
CREATE TABLE IF NOT EXISTS telemetry_readings (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    recorded_at DATETIME(3) NOT NULL,
    epoch_ms    BIGINT NOT NULL,
    client_id   VARCHAR(128) NOT NULL,
    topic       VARCHAR(191) NOT NULL,
    temperature DOUBLE NULL,
    humidity    DOUBLE NULL,
    threshold   DOUBLE NULL,
    led_on      TINYINT(1) NULL,
    INDEX idx_telemetry_time (recorded_at DESC),
    INDEX idx_telemetry_client_time (client_id, recorded_at DESC),
    INDEX idx_telemetry_topic_time (topic, recorded_at DESC),
    CONSTRAINT fk_telemetry_device
        FOREIGN KEY (client_id) REFERENCES devices(client_id)
        ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. Lich su thay doi nguong canh bao (Audit dieu khien tu Web / CLI)
CREATE TABLE IF NOT EXISTS threshold_history (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    changed_at      DATETIME(3) NOT NULL,
    epoch_ms        BIGINT NOT NULL,
    client_id       VARCHAR(128) NOT NULL,
    topic           VARCHAR(191) NOT NULL,
    threshold_value DOUBLE NOT NULL,
    qos             TINYINT NOT NULL,
    retained        TINYINT(1) NOT NULL,
    INDEX idx_threshold_time (changed_at DESC),
    CONSTRAINT fk_threshold_device
        FOREIGN KEY (client_id) REFERENCES devices(client_id)
        ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. Nhat ky toan bo ban tin tho di qua Broker (Audit Log)
CREATE TABLE IF NOT EXISTS mqtt_raw_logs (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    received_at DATETIME(3) NOT NULL,
    epoch_ms    BIGINT NOT NULL,
    client_id   VARCHAR(128) NOT NULL,
    topic       VARCHAR(191) NOT NULL,
    qos         TINYINT NOT NULL,
    retained    TINYINT(1) NOT NULL,
    payload     TEXT NOT NULL,
    INDEX idx_raw_topic_time (topic, received_at DESC),
    INDEX idx_raw_client_time (client_id, received_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. Trang thai Retained Message ben vung (khoi phuc khi Broker khoi dong lai)
CREATE TABLE IF NOT EXISTS retained_messages (
    topic      VARCHAR(191) NOT NULL PRIMARY KEY,
    payload    TEXT NOT NULL,
    qos        TINYINT NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    epoch_ms   BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 6. View bao cao thong ke theo gio & thiet bi
CREATE OR REPLACE VIEW v_hourly_sensor_report AS
SELECT
    DATE_FORMAT(recorded_at, '%Y-%m-%d %H:00:00') AS hour_bucket,
    client_id,
    COUNT(*)                                       AS sample_count,
    ROUND(AVG(temperature), 2)                     AS avg_temp,
    MIN(temperature)                               AS min_temp,
    MAX(temperature)                               AS max_temp,
    ROUND(AVG(humidity), 2)                        AS avg_humidity,
    SUM(CASE WHEN led_on = 1 THEN 1 ELSE 0 END)    AS led_on_samples
FROM telemetry_readings
GROUP BY hour_bucket, client_id
ORDER BY hour_bucket DESC, client_id;

-- 7. View trang thai thiet bi & chi so moi nhat
CREATE OR REPLACE VIEW v_latest_device_status AS
SELECT
    d.client_id,
    d.status,
    d.first_seen_at,
    d.last_seen_at,
    t.recorded_at AS last_reading_at,
    t.temperature,
    t.humidity,
    t.threshold,
    t.led_on
FROM devices d
LEFT JOIN telemetry_readings t
    ON t.id = (
        SELECT t2.id
        FROM telemetry_readings t2
        WHERE t2.client_id = d.client_id
        ORDER BY t2.id DESC
        LIMIT 1
    );
