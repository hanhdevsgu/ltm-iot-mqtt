import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Tang truy cap MySQL tach biet cho MiniBroker (Connection Pool HikariCP + Transaction).
 * Luu 5 bang chuan hoa (devices, telemetry_readings, threshold_history, mqtt_raw_logs, retained_messages)
 * cung 2 view bao cao (v_hourly_sensor_report, v_latest_device_status).
 */
public class MqttDatabase implements AutoCloseable {
    /**
     * Cau hinh ket noi MySQL. Thu tu uu tien: bien moi truong MYSQL_* -> file db.properties -> mac dinh.
     */
    public record DbConfig(String host, int port, String database, String user, String password) {
        public static DbConfig fromDefaultsAndFiles() {
            Properties fileProps = new Properties();
            Path localProps = Path.of("db.properties");
            if (Files.isRegularFile(localProps)) {
                try (InputStream in = Files.newInputStream(localProps)) {
                    fileProps.load(in);
                } catch (IOException ignored) {}
            }
            String host = pick("MYSQL_HOST", fileProps.getProperty("db.host"), "localhost");
            int port = Integer.parseInt(pick("MYSQL_PORT", fileProps.getProperty("db.port"), "3306"));
            String db = pick("MYSQL_DB", fileProps.getProperty("db.name"), "iot_mqtt");
            String user = pick("MYSQL_USER", fileProps.getProperty("db.user"), "root");
            String pass = pick("MYSQL_PASSWORD", fileProps.getProperty("db.password"), "");
            return new DbConfig(host, port, db, user, pass);
        }

        private static String pick(String envKey, String fileVal, String fallback) {
            String env = System.getenv(envKey);
            if (env != null && !env.isBlank()) return env.trim();
            if (fileVal != null && !fileVal.isBlank()) return fileVal.trim();
            return fallback;
        }
    }

    public record RetainedRecord(String topic, String payload, int qos) {}

    // Chi cho phep ten DB gom chu, so, '_' vi CREATE DATABASE khong bind duoc qua PreparedStatement
    private static final Pattern VALID_DB_NAME = Pattern.compile("^[a-zA-Z0-9_]{1,64}$");
    private static final String JDBC_PARAMS =
            "useSSL=false&allowPublicKeyRetrieval=true&useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Ho_Chi_Minh";

    private final HikariDataSource pool;
    private final DbConfig config;

    private MqttDatabase(HikariDataSource pool, DbConfig config) {
        this.pool = pool;
        this.config = config;
    }

    public DbConfig getConfig() {
        return config;
    }

    /**
     * Ket noi MySQL Server, tao database neu chua co, mo HikariCP pool va khoi tao 5 bang + 2 view.
     */
    public static MqttDatabase connect(DbConfig cfg) throws SQLException {
        if (!VALID_DB_NAME.matcher(cfg.database()).matches()) {
            throw new IllegalArgumentException("Ten database chi duoc chua chu, so va '_' (1..64 ky tu)");
        }
        // Ket noi muc server truoc de dam bao schema ton tai truoc khi mo pool vao DB cu the
        String serverUrl = String.format("jdbc:mysql://%s:%d/?%s", cfg.host(), cfg.port(), JDBC_PARAMS);
        try (Connection bootstrap = DriverManager.getConnection(serverUrl, cfg.user(), cfg.password());
             Statement st = bootstrap.createStatement()) {
            st.execute("CREATE DATABASE IF NOT EXISTS `" + cfg.database()
                    + "` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci");
        }

        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(String.format("jdbc:mysql://%s:%d/%s?%s",
                cfg.host(), cfg.port(), cfg.database(), JDBC_PARAMS));
        hc.setUsername(cfg.user());
        hc.setPassword(cfg.password());
        hc.setMaximumPoolSize(10);
        hc.setMinimumIdle(2);
        hc.setConnectionTimeout(5000);
        hc.setPoolName("MiniBrokerMySQLPool");
        hc.addDataSourceProperty("cachePrepStmts", "true");
        hc.addDataSourceProperty("prepStmtCacheSize", "50");

        HikariDataSource ds = new HikariDataSource(hc);
        MqttDatabase db = new MqttDatabase(ds, cfg);
        db.initSchema();
        return db;
    }

    /**
     * Tu dong tao 5 bang (devices, telemetry_readings, threshold_history, mqtt_raw_logs,
     * retained_messages) va 2 view bao cao neu chua ton tai trong database.
     */
    private void initSchema() throws SQLException {
        String[] statements = {
            """
            CREATE TABLE IF NOT EXISTS devices (
                client_id     VARCHAR(128) NOT NULL PRIMARY KEY,
                username      VARCHAR(64) NULL,
                status        ENUM('ONLINE', 'OFFLINE') NOT NULL DEFAULT 'ONLINE',
                first_seen_at DATETIME(3) NOT NULL,
                last_seen_at  DATETIME(3) NOT NULL,
                INDEX idx_devices_status_seen (status, last_seen_at DESC)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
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
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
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
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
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
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            CREATE TABLE IF NOT EXISTS retained_messages (
                topic      VARCHAR(191) NOT NULL PRIMARY KEY,
                payload    TEXT NOT NULL,
                qos        TINYINT NOT NULL,
                updated_at DATETIME(3) NOT NULL,
                epoch_ms   BIGINT NOT NULL
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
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
            ORDER BY hour_bucket DESC, client_id
            """,
            """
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
                )
            """
        };
        try (Connection conn = pool.getConnection(); Statement st = conn.createStatement()) {
            for (String sql : statements) {
                st.execute(sql);
            }
        }
    }

    /**
     * Ghi nhan client MQTT dang ONLINE vao bang devices (giu nguyen first_seen_at neu da ton tai).
     */
    public void markDeviceOnline(String clientId, String username) {
        String id = safeClientId(clientId);
        Timestamp now = new Timestamp(System.currentTimeMillis());
        String sql = """
            INSERT INTO devices (client_id, username, status, first_seen_at, last_seen_at)
            VALUES (?, ?, 'ONLINE', ?, ?)
            ON DUPLICATE KEY UPDATE
                username = COALESCE(VALUES(username), username),
                status = 'ONLINE',
                last_seen_at = VALUES(last_seen_at)
        """;
        try (Connection conn = pool.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, id);
            if (username == null || username.isBlank()) ps.setNull(2, Types.VARCHAR);
            else ps.setString(2, username);
            ps.setTimestamp(3, now);
            ps.setTimestamp(4, now);
            ps.executeUpdate();
        } catch (SQLException e) {
            System.err.println("[DB] Loi cap nhat trang thai ONLINE (" + id + "): " + e.getMessage());
        }
    }

    /**
     * Cap nhat client thanh OFFLINE trong bang devices khi DISCONNECT hoac CONNECTION LOST.
     */
    public void markDeviceOffline(String clientId) {
        String id = safeClientId(clientId);
        Timestamp now = new Timestamp(System.currentTimeMillis());
        String sql = "UPDATE devices SET status = 'OFFLINE', last_seen_at = ? WHERE client_id = ?";
        try (Connection conn = pool.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, now);
            ps.setString(2, id);
            ps.executeUpdate();
        } catch (SQLException e) {
            System.err.println("[DB] Loi cap nhat trang thai OFFLINE (" + id + "): " + e.getMessage());
        }
    }

    /**
     * Luu tron ven 1 ban tin PUBLISH di qua Broker vao MySQL trong cung 1 JDBC Transaction:
     *   1. devices (dam bao client_id ton tai cho khoa ngoai)
     *   2. mqtt_raw_logs (toan bo ban tin tho)
     *   3. telemetry_readings (neu la JSON du lieu cam bien)
     *   4. threshold_history (neu la lenh doi nguong tren topic threshold/set)
     *   5. retained_messages (neu co co retained=true)
     */
    public void savePublishMessage(String clientId, String topic, int qos, boolean retained, String payload) {
        String id = safeClientId(clientId);
        long nowMs = System.currentTimeMillis();
        Timestamp nowTs = new Timestamp(nowMs);
        String body = payload != null ? payload : "";

        // Boc tach gia tri so/boolean tu JSON payload (khong can thu vien JSON ngoai)
        Double temp = findNumber(body, "temperature", "temp");
        Double hum = findNumber(body, "humidity", "hum");
        Double jsonThreshold = findNumber(body, "threshold");
        Boolean led = findBool(body, "led");
        Double cmdThreshold = isThresholdTopic(topic) ? parseStrictDouble(body) : null;

        try (Connection conn = pool.getConnection()) {
            conn.setAutoCommit(false); // Bat transaction: hoac ghi thanh cong ca cum, hoac rollback het
            try {
                upsertDeviceOnActivity(conn, id, nowTs);
                insertRawLog(conn, nowTs, nowMs, id, topic, qos, retained, body);

                if (temp != null || hum != null || led != null) {
                    insertTelemetry(conn, nowTs, nowMs, id, topic, temp, hum, jsonThreshold, led);
                }
                if (cmdThreshold != null) {
                    insertThresholdHistory(conn, nowTs, nowMs, id, topic, cmdThreshold, qos, retained);
                }
                if (retained) {
                    syncRetainedMessage(conn, topic, body, qos, nowTs, nowMs);
                }
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        } catch (SQLException e) {
            System.err.println("[DB] Loi luu ban tin [" + topic + "]: " + e.getMessage());
        }
    }

    /**
     * Doc tat ca ban tin retained da luu trong bang retained_messages de nap lai luc khoi dong Broker.
     */
    public List<RetainedRecord> loadRetainedMessages() {
        List<RetainedRecord> list = new ArrayList<>();
        String sql = "SELECT topic, payload, qos FROM retained_messages";
        try (Connection conn = pool.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                String payload = rs.getString("payload");
                if (payload != null && !payload.isEmpty()) {
                    list.add(new RetainedRecord(rs.getString("topic"), payload, rs.getInt("qos")));
                }
            }
        } catch (SQLException e) {
            System.err.println("[DB] Loi doc retained_messages: " + e.getMessage());
        }
        return list;
    }

    /**
     * In bao cao tong hop tu cac bang va 2 view MySQL (phuc vu lenh MiniBroker --report).
     */
    public void printReport(PrintStream out) throws SQLException {
        out.printf("=== MySQL Database: %s:%d/%s ===%n", config.host(), config.port(), config.database());
        try (Connection conn = pool.getConnection(); Statement st = conn.createStatement()) {
            try (ResultSet rs = st.executeQuery(
                    "SELECT (SELECT COUNT(*) FROM devices), (SELECT COUNT(*) FROM telemetry_readings), "
                            + "(SELECT COUNT(*) FROM threshold_history), (SELECT COUNT(*) FROM mqtt_raw_logs)")) {
                if (rs.next()) {
                    out.printf("Thong ke: %d thiet bi | %d mau cam bien | %d lan doi nguong | %d tong log MQTT%n",
                            rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4));
                }
            }

            out.println("\n--- Trang thai thiet bi (v_latest_device_status) ---");
            try (ResultSet rs = st.executeQuery(
                    "SELECT client_id, status, last_seen_at, temperature, humidity, threshold, led_on "
                            + "FROM v_latest_device_status ORDER BY last_seen_at DESC")) {
                boolean any = false;
                while (rs.next()) {
                    any = true;
                    Object ledObj = rs.getObject("led_on");
                    String ledStr = ledObj == null ? "-" : (rs.getInt("led_on") == 1 ? "BAT" : "TAT");
                    out.printf("  %-22s [%-7s] seen=%s | T=%s H=%s Th=%s LED=%s%n",
                            rs.getString("client_id"), rs.getString("status"), rs.getString("last_seen_at"),
                            rs.getObject("temperature"), rs.getObject("humidity"),
                            rs.getObject("threshold"), ledStr);
                }
                if (!any) out.println("  (chua co thiet bi nao)");
            }

            out.println("\n--- Bao cao theo gio (v_hourly_sensor_report) ---");
            try (ResultSet rs = st.executeQuery(
                    "SELECT hour_bucket, client_id, sample_count, avg_temp, min_temp, max_temp, avg_humidity, led_on_samples "
                            + "FROM v_hourly_sensor_report LIMIT 10")) {
                boolean any = false;
                while (rs.next()) {
                    any = true;
                    out.printf("  %s | %-20s | mau=%d | TB=%.2f (%.1f..%.1f)C | H=%.2f%% | LED_BAT=%d%n",
                            rs.getString("hour_bucket"), rs.getString("client_id"), rs.getLong("sample_count"),
                            rs.getDouble("avg_temp"), rs.getDouble("min_temp"), rs.getDouble("max_temp"),
                            rs.getDouble("avg_humidity"), rs.getLong("led_on_samples"));
                }
                if (!any) out.println("  (chua co du lieu cam bien)");
            }

            out.println("\n--- 10 lan doi nguong gan nhat (threshold_history) ---");
            try (ResultSet rs = st.executeQuery(
                    "SELECT changed_at, client_id, threshold_value, retained FROM threshold_history ORDER BY id DESC LIMIT 10")) {
                boolean any = false;
                while (rs.next()) {
                    any = true;
                    out.printf("  [%s] %-20s -> nguong=%.1f (retained=%d)%n",
                            rs.getString("changed_at"), rs.getString("client_id"),
                            rs.getDouble("threshold_value"), rs.getInt("retained"));
                }
                if (!any) out.println("  (chua co lich su doi nguong)");
            }
        }
    }

    @Override
    public void close() {
        if (!pool.isClosed()) {
            pool.close();
        }
    }

    // Dam bao client_id luon ton tai & ONLINE trong bang devices truoc khi insert bang con (FOREIGN KEY)
    private static void upsertDeviceOnActivity(Connection conn, String clientId, Timestamp now) throws SQLException {
        String sql = """
            INSERT INTO devices (client_id, status, first_seen_at, last_seen_at)
            VALUES (?, 'ONLINE', ?, ?)
            ON DUPLICATE KEY UPDATE
                status = 'ONLINE',
                last_seen_at = VALUES(last_seen_at)
        """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, clientId);
            ps.setTimestamp(2, now);
            ps.setTimestamp(3, now);
            ps.executeUpdate();
        }
    }

    // Ghi 100% moi ban tin MQTT (chua boc tach) vao bang mqtt_raw_logs de truy vet day du
    private static void insertRawLog(Connection conn, Timestamp ts, long ms, String clientId,
                                     String topic, int qos, boolean retained, String payload) throws SQLException {
        String sql = """
            INSERT INTO mqtt_raw_logs (received_at, epoch_ms, client_id, topic, qos, retained, payload)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, ts);
            ps.setLong(2, ms);
            ps.setString(3, clientId);
            ps.setString(4, truncate(topic, 191));
            ps.setInt(5, qos);
            ps.setInt(6, retained ? 1 : 0);
            ps.setString(7, payload);
            ps.executeUpdate();
        }
    }

    // Ghi du lieu cam bien da tach cot (nhiet do, do am, nguong, LED) vao telemetry_readings
    private static void insertTelemetry(Connection conn, Timestamp ts, long ms, String clientId, String topic,
                                        Double temp, Double hum, Double threshold, Boolean led) throws SQLException {
        String sql = """
            INSERT INTO telemetry_readings
                (recorded_at, epoch_ms, client_id, topic, temperature, humidity, threshold, led_on)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, ts);
            ps.setLong(2, ms);
            ps.setString(3, clientId);
            ps.setString(4, truncate(topic, 191));
            setDoubleOrNull(ps, 5, temp);
            setDoubleOrNull(ps, 6, hum);
            setDoubleOrNull(ps, 7, threshold);
            setBoolIntOrNull(ps, 8, led);
            ps.executeUpdate();
        }
    }

    // Ghi lich su moi lan Web hoac CLI gui lenh dat nguong moi vao bang threshold_history
    private static void insertThresholdHistory(Connection conn, Timestamp ts, long ms, String clientId, String topic,
                                               double val, int qos, boolean retained) throws SQLException {
        String sql = """
            INSERT INTO threshold_history (changed_at, epoch_ms, client_id, topic, threshold_value, qos, retained)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, ts);
            ps.setLong(2, ms);
            ps.setString(3, clientId);
            ps.setString(4, truncate(topic, 191));
            ps.setDouble(5, val);
            ps.setInt(6, qos);
            ps.setInt(7, retained ? 1 : 0);
            ps.executeUpdate();
        }
    }

    // Dong bo ban tin retained vao retained_messages (theo chuan MQTT: payload rong -> xoa retained)
    private static void syncRetainedMessage(Connection conn, String topic, String payload, int qos,
                                            Timestamp ts, long ms) throws SQLException {
        String key = truncate(topic, 191);
        if (payload.isEmpty()) {
            try (PreparedStatement del = conn.prepareStatement("DELETE FROM retained_messages WHERE topic = ?")) {
                del.setString(1, key);
                del.executeUpdate();
            }
            return;
        }
        String sql = """
            INSERT INTO retained_messages (topic, payload, qos, updated_at, epoch_ms)
            VALUES (?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                payload = VALUES(payload),
                qos = VALUES(qos),
                updated_at = VALUES(updated_at),
                epoch_ms = VALUES(epoch_ms)
        """;
        try (PreparedStatement up = conn.prepareStatement(sql)) {
            up.setString(1, key);
            up.setString(2, payload);
            up.setInt(3, qos);
            up.setTimestamp(4, ts);
            up.setLong(5, ms);
            up.executeUpdate();
        }
    }

    private static String safeClientId(String clientId) {
        if (clientId == null || clientId.isBlank()) return "unknown";
        return truncate(clientId, 128);
    }

    private static String truncate(String s, int maxLen) {
        return s.length() <= maxLen ? s : s.substring(0, maxLen);
    }

    private static boolean isThresholdTopic(String topic) {
        return "esp32/threshold/set".equals(topic) || (topic != null && topic.endsWith("/threshold/set"));
    }

    private static Double findNumber(String json, String... keys) {
        for (String key : keys) {
            Matcher m = Pattern.compile("\"" + key + "\"\\s*:\\s*(-?[0-9]+(?:\\.[0-9]+)?)").matcher(json);
            if (m.find()) return Double.valueOf(m.group(1));
        }
        return null;
    }

    private static Boolean findBool(String json, String key) {
        Matcher m = Pattern.compile("\"" + key + "\"\\s*:\\s*(true|false)").matcher(json);
        return m.find() ? Boolean.valueOf(m.group(1)) : null;
    }

    private static Double parseStrictDouble(String text) {
        try {
            return Double.valueOf(text.trim());
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static void setDoubleOrNull(PreparedStatement ps, int index, Double value) throws SQLException {
        if (value == null) ps.setNull(index, Types.DOUBLE);
        else ps.setDouble(index, value);
    }

    private static void setBoolIntOrNull(PreparedStatement ps, int index, Boolean value) throws SQLException {
        if (value == null) ps.setNull(index, Types.TINYINT);
        else ps.setInt(index, value ? 1 : 0);
    }
}
