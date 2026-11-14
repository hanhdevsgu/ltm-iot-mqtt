import io.moquette.BrokerConstants;
import io.moquette.broker.Server;
import io.moquette.broker.config.MemoryConfig;
import io.moquette.broker.security.IAuthenticator;
import io.moquette.interception.AbstractInterceptHandler;
import io.moquette.interception.InterceptHandler;
import io.moquette.interception.messages.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.util.*;

/**
 * MQTT Broker viet bang Java su dung thu vien Moquette (io.moquette.broker.Server).
 * Thay the Mosquitto: ho tro TCP 1883, WebSocket 9001, QoS 0/1/2, Retain, Wildcard, LWT, Auth.
 *   java -cp ".;lib/*" MiniBroker
 *   java -cp ".;lib/*" MiniBroker 1883 --auth user1:123456
 */
public class MiniBroker {
    static void log(String m) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] " + m);
    }

    public static void main(String[] args) throws Exception {
        int port = 1883;
        String authUser = null;
        String authPass = null;

        for (int i = 0; i < args.length; i++) {
            if ("--auth".equals(args[i]) && i + 1 < args.length) {
                String[] parts = args[++i].split(":", 2);
                if (parts.length == 2) {
                    authUser = parts[0];
                    authPass = parts[1];
                }
            } else {
                port = Integer.parseInt(args[i]);
            }
        }

        Properties props = new Properties();
        props.setProperty(BrokerConstants.HOST_PROPERTY_NAME, "0.0.0.0");
        props.setProperty(BrokerConstants.PORT_PROPERTY_NAME, String.valueOf(port));
        props.setProperty(BrokerConstants.WEB_SOCKET_PORT_PROPERTY_NAME, "9001");
        props.setProperty(BrokerConstants.PERSISTENCE_ENABLED_PROPERTY_NAME, "false");
        props.setProperty(BrokerConstants.ALLOW_ANONYMOUS_PROPERTY_NAME, authUser == null ? "true" : "false");

        List<InterceptHandler> handlers = List.of(new AbstractInterceptHandler() {
            @Override public String getID() { return "MiniBrokerLogger"; }

            @Override public void onConnect(InterceptConnectMessage msg) {
                log("CONNECT: " + msg.getClientID());
            }

            @Override public void onDisconnect(InterceptDisconnectMessage msg) {
                log("DISCONNECT: " + msg.getClientID());
            }

            @Override public void onConnectionLost(InterceptConnectionLostMessage msg) {
                log("CONNECTION LOST: " + msg.getClientID());
            }

            @Override public void onSubscribe(InterceptSubscribeMessage msg) {
                log("SUBSCRIBE [" + msg.getTopicFilter() + "] <- " + msg.getClientID());
            }

            @Override public void onPublish(InterceptPublishMessage msg) {
                byte[] bytes = new byte[msg.getPayload().readableBytes()];
                msg.getPayload().getBytes(msg.getPayload().readerIndex(), bytes);
                String text = new String(bytes, StandardCharsets.UTF_8);
                log("PUBLISH " + msg.getTopicName() + " <- " + msg.getClientID() + " : " + text);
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
        log("Moquette MQTT Broker dang lang nghe TCP cong " + port + " & WebSocket cong 9001"
                + (authUser != null ? " (auth bat)" : ""));

        Runtime.getRuntime().addShutdownHook(new Thread(broker::stopServer));
        Thread.currentThread().join();
    }
}
