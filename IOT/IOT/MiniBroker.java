import io.moquette.BrokerConstants;
import io.moquette.broker.Server;
import io.moquette.broker.config.MemoryConfig;
import io.moquette.broker.security.IAuthenticator;
import io.moquette.interception.AbstractInterceptHandler;
import io.moquette.interception.InterceptHandler;
import io.moquette.interception.messages.*;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.LocalTime;
import java.util.*;

/**
 * MQTT Broker viet bang Java su dung thu vien Moquette (io.moquette.broker.Server),
 * ket noi MqttDatabase luu toan bo du lieu vao MySQL Server phuc vu bao cao & giam sat.
 *   java -cp "target/classes;lib/*" MiniBroker
 *   java -cp "target/classes;lib/*" MiniBroker --db-host localhost --db-user root --db-pass 123456
 *   java -cp "target/classes;lib/*" MiniBroker 1883 --auth user1:123456
 *   java -cp "target/classes;lib/*" MiniBroker --report
 */
public class MiniBroker {
    // Client ID noi bo dung khi nap lai ban tin retained tu MySQL vao RAM Moquette,
    // giup onPublish nhan biet va khong ghi trung nguoc lai vao database.
    private static final String INTERNAL_REPLAY_CLIENT = "MiniBrokerDB";

    static void log(String m) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] " + m);
    }

    /**
     * Khoi phuc cac ban tin retained (vd: nguong canh bao gan nhat) da luu trong bang
     * retained_messages cua MySQL vao lai Broker ngay khi MiniBroker khoi dong.
     */
    private static int restoreRetainedMessages(Server broker, MqttDatabase db) {
        int count = 0;
        for (MqttDatabase.RetainedRecord rec : db.loadRetainedMessages()) {
            int qos = Math.max(0, Math.min(2, rec.qos()));
            MqttPublishMessage msg = MqttMessageBuilders.publish()
                    .topicName(rec.topic())
                    .retained(true)
                    .qos(MqttQoS.valueOf(qos))
                    .payload(Unpooled.copiedBuffer(rec.payload(), StandardCharsets.UTF_8))
                    .build();
            broker.internalPublish(msg, INTERNAL_REPLAY_CLIENT);
            count++;
        }
        return count;
    }

    public static void main(String[] args) throws Exception {
        int port = 1883;
        String authUser = null;
        String authPass = null;
        boolean reportOnly = false;

        MqttDatabase.DbConfig defaults = MqttDatabase.DbConfig.fromDefaultsAndFiles();
        String dbHost = defaults.host();
        int dbPort = defaults.port();
        String dbName = defaults.database();
        String dbUser = defaults.user();
        String dbPass = defaults.password();

        for (int i = 0; i < args.length; i++) {
            if ("--auth".equals(args[i]) && i + 1 < args.length) {
                String[] parts = args[++i].split(":", 2);
                if (parts.length == 2) {
                    authUser = parts[0];
                    authPass = parts[1];
                }
            } else if ("--db-host".equals(args[i]) && i + 1 < args.length) {
                dbHost = args[++i];
            } else if ("--db-port".equals(args[i]) && i + 1 < args.length) {
                dbPort = Integer.parseInt(args[++i]);
            } else if ("--db-name".equals(args[i]) && i + 1 < args.length) {
                dbName = args[++i];
            } else if ("--db-user".equals(args[i]) && i + 1 < args.length) {
                dbUser = args[++i];
            } else if ("--db-pass".equals(args[i]) && i + 1 < args.length) {
                dbPass = args[++i];
            } else if ("--report".equals(args[i]) || "--dump".equals(args[i])) {
                reportOnly = true;
            } else {
                port = Integer.parseInt(args[i]);
            }
        }

        // Khoi tao ket noi pool MySQL (HikariCP) + tu tao database/bang/view neu chua co
        MqttDatabase.DbConfig dbConfig = new MqttDatabase.DbConfig(dbHost, dbPort, dbName, dbUser, dbPass);
        final MqttDatabase db;
        try {
            db = MqttDatabase.connect(dbConfig);
        } catch (SQLException e) {
            System.err.printf("Khong ket noi duoc MySQL tai %s:%d/%s (user=%s).%n",
                    dbHost, dbPort, dbName, dbUser);
            System.err.println("Hay kiem tra MySQL Server da bat chua, hoac truyen --db-user / --db-pass / db.properties.");
            System.err.println("Chi tiet loi: " + e.getMessage());
            System.exit(1);
            return;
        }

        // Che do xem bao cao nhanh tu MySQL roi thoat (khong bat MQTT Broker)
        if (reportOnly) {
            try (db) {
                db.printReport(System.out);
            }
            return;
        }

        Properties props = new Properties();
        props.setProperty(BrokerConstants.HOST_PROPERTY_NAME, "0.0.0.0");
        props.setProperty(BrokerConstants.PORT_PROPERTY_NAME, String.valueOf(port));
        props.setProperty(BrokerConstants.WEB_SOCKET_PORT_PROPERTY_NAME, "9001");
        // Tat luu tru file cuc bo cua Moquette vi toan bo retained & log da duoc luu o MySQL
        props.setProperty(BrokerConstants.PERSISTENCE_ENABLED_PROPERTY_NAME, "false");
        props.setProperty(BrokerConstants.ALLOW_ANONYMOUS_PROPERTY_NAME, authUser == null ? "true" : "false");

        // Gan InterceptHandler de chan bat moi su kien MQTT di qua Broker va ghi vao MySQL
        List<InterceptHandler> handlers = List.of(new AbstractInterceptHandler() {
            @Override public String getID() { return "MiniBrokerLogger"; }

            // Client ket noi -> ghi nhan trang thai ONLINE trong bang devices
            @Override public void onConnect(InterceptConnectMessage msg) {
                db.markDeviceOnline(msg.getClientID(), msg.getUsername());
                log("CONNECT: " + msg.getClientID());
            }

            // Client chu dong ngat ket noi -> cap nhat OFFLINE trong bang devices
            @Override public void onDisconnect(InterceptDisconnectMessage msg) {
                db.markDeviceOffline(msg.getClientID());
                log("DISCONNECT: " + msg.getClientID());
            }

            // Client mat ket noi dot ngot / het timeout keep-alive -> cap nhat OFFLINE
            @Override public void onConnectionLost(InterceptConnectionLostMessage msg) {
                db.markDeviceOffline(msg.getClientID());
                log("CONNECTION LOST: " + msg.getClientID());
            }

            @Override public void onSubscribe(InterceptSubscribeMessage msg) {
                log("SUBSCRIBE [" + msg.getTopicFilter() + "] <- " + msg.getClientID());
            }

            // Moi ban tin PUBLISH tu ESP32 / Web / CLI di qua Broker deu duoc phan loai & luu MySQL
            @Override public void onPublish(InterceptPublishMessage msg) {
                // Bo qua ban tin do Broker tu phat lai luc khoi dong de tranh ghi trung vao DB
                if (INTERNAL_REPLAY_CLIENT.equals(msg.getClientID())) return;
                byte[] bytes = new byte[msg.getPayload().readableBytes()];
                msg.getPayload().getBytes(msg.getPayload().readerIndex(), bytes);
                String text = new String(bytes, StandardCharsets.UTF_8);
                int qos = msg.getQos() != null ? msg.getQos().value() : 0;
                boolean retained = msg.isRetainFlag();
                db.savePublishMessage(msg.getClientID(), msg.getTopicName(), qos, retained, text);
                log("PUBLISH " + msg.getTopicName() + " <- " + msg.getClientID() + " : " + text
                        + (retained ? " [RETAINED]" : ""));
            }

            @Override public void onSessionLoopError(Throwable cause) {
                log("SESSION ERROR: " + (cause != null ? cause.getMessage() : "unknown"));
            }
        });

        IAuthenticator authenticator = null;
        if (authUser != null) {
            final String u = authUser, p = authPass;
            authenticator = (clientId, username, password) ->
                    u.equals(username) && password != null && p.equals(new String(password, StandardCharsets.UTF_8));
        }

        Server broker = new Server();
        broker.startServer(new MemoryConfig(props), handlers, null, authenticator, null);
        // Nap lai cac ban tin retained tu MySQL sau khi Broker mo cong lang nghe
        int restored = restoreRetainedMessages(broker, db);
        log("Moquette MQTT Broker dang lang nghe TCP cong " + port + " & WebSocket cong 9001"
                + (authUser != null ? " (auth bat)" : ""));
        log(String.format("MySQL Database: %s:%d/%s%s",
                dbHost, dbPort, dbName,
                restored > 0 ? " (da khoi phuc " + restored + " ban tin retained)" : ""));

        // Dong Broker va giai phong HikariCP connection pool an toan khi thoat chuong trinh
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            broker.stopServer();
            db.close();
        }));
        Thread.currentThread().join();
    }
}
