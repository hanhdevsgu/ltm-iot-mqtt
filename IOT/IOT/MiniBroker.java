import java.io.*;
import java.net.*;
import java.time.LocalTime;
import java.util.*;
import java.util.concurrent.*;

/** MQTT broker don gian (thay Mosquitto): CONNECT (auth + LWT), PUBLISH (QoS 0/1/2), SUBSCRIBE, retain, ping. */
public class MiniBroker {
    static final Set<Session> sessions = ConcurrentHashMap.newKeySet();
    static final Map<String, byte[]> retained = new ConcurrentHashMap<>();
    static String authUser = null;
    static String authPass = null;

    public static void main(String[] args) throws Exception {
        int port = 1883;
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
        try (ServerSocket ss = new ServerSocket(port)) {
            log("Broker dang lang nghe cong " + port + (authUser != null ? " (auth bat)" : ""));
            while (true) {
                Socket s = ss.accept();
                new Thread(new Session(s), "client-" + s.getRemoteSocketAddress()).start();
            }
        }
    }

    static void log(String m) { System.out.println("[" + LocalTime.now().withNano(0) + "] " + m); }

    static byte[] publishBody(String topic, byte[] payload) {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        Mqtt.str(b, topic);
        b.write(payload, 0, payload.length);
        return b.toByteArray();
    }

    static void route(String topic, byte[] payload) {
        byte[] body = publishBody(topic, payload);
        for (Session s : sessions) {
            if (s.wants(topic)) {
                try { Mqtt.write(s.out, 0x30, body); } catch (IOException e) { s.close(); }
            }
        }
    }

    static class Session implements Runnable {
        final Socket sock;
        OutputStream out;
        String clientId = "?";
        final Set<String> filters = ConcurrentHashMap.newKeySet();
        final Map<Integer, PendingPublish> qos2Pending = new ConcurrentHashMap<>();
        boolean willFlag = false;
        boolean willRetain = false;
        String willTopic = null;
        byte[] willPayload = null;
        boolean cleanDisconnect = false;

        record PendingPublish(String topic, byte[] payload, boolean retain) {}

        Session(Socket s) { this.sock = s; }

        boolean wants(String topic) {
            for (String f : filters) if (Mqtt.matches(f, topic)) return true;
            return false;
        }

        void close() {
            sessions.remove(this);
            try { sock.close(); } catch (IOException ignored) {}
        }

        void handlePublish(String topic, byte[] payload, boolean retain) {
            if (retain) {
                if (payload.length == 0) retained.remove(topic);
                else retained.put(topic, payload);
            }
            log("PUBLISH " + topic + " <- " + clientId + " (" + payload.length + "B)");
            route(topic, payload);
        }

        public void run() {
            try {
                DataInputStream in = new DataInputStream(new BufferedInputStream(sock.getInputStream()));
                out = new BufferedOutputStream(sock.getOutputStream());
                while (true) {
                    Mqtt.Packet p = Mqtt.read(in);
                    Mqtt.Reader r = new Mqtt.Reader(p.body);
                    switch (p.type) {
                        case 1 -> { // CONNECT
                            r.str(); r.u8();            // ten giao thuc, level
                            int flags = r.u8();         // connect flags
                            int keepAlive = r.u16();
                            clientId = r.str();

                            boolean hasWill = (flags & 0x04) != 0;
                            boolean wRetain = (flags & 0x20) != 0;
                            boolean hasPass = (flags & 0x40) != 0;
                            boolean hasUser = (flags & 0x80) != 0;

                            if (hasWill) {
                                willTopic = r.str();
                                int wLen = r.u16();
                                willPayload = new byte[wLen];
                                for (int i = 0; i < wLen; i++) willPayload[i] = (byte) r.u8();
                                willRetain = wRetain;
                                willFlag = true;
                            }
                            String user = hasUser ? r.str() : null;
                            String pass = hasPass ? r.str() : null;

                            if (authUser != null && (!authUser.equals(user) || !authPass.equals(pass))) {
                                Mqtt.write(out, 0x20, new byte[]{0, 5}); // 5 = Not Authorized
                                log("CONNECT tu choi (sai user/pass): " + clientId);
                                cleanDisconnect = true;
                                return;
                            }

                            // Dong session cu neu trung clientId
                            if (!clientId.isEmpty()) {
                                for (Session old : sessions) {
                                    if (old != this && clientId.equals(old.clientId)) {
                                        old.cleanDisconnect = true;
                                        old.close();
                                    }
                                }
                            }

                            if (keepAlive > 0) sock.setSoTimeout(keepAlive * 1500);
                            sessions.add(this);
                            Mqtt.write(out, 0x20, new byte[]{0, 0});
                            log("CONNECT: " + clientId);
                        }
                        case 3 -> { // PUBLISH (QoS 0, 1, 2)
                            int qos = (p.flags >> 1) & 3;
                            boolean retain = (p.flags & 1) != 0;
                            String topic = r.str();
                            int id = qos > 0 ? r.u16() : 0;
                            byte[] payload = r.rest();
                            if (qos == 1) {
                                Mqtt.write(out, 0x40, new byte[]{(byte) (id >> 8), (byte) id});
                                handlePublish(topic, payload, retain);
                            } else if (qos == 2) {
                                qos2Pending.put(id, new PendingPublish(topic, payload, retain));
                                Mqtt.write(out, 0x50, new byte[]{(byte) (id >> 8), (byte) id}); // PUBREC
                            } else {
                                handlePublish(topic, payload, retain);
                            }
                        }
                        case 6 -> { // PUBREL (QoS 2 buoc 2)
                            int id = r.u16();
                            PendingPublish pp = qos2Pending.remove(id);
                            Mqtt.write(out, 0x70, new byte[]{(byte) (id >> 8), (byte) id}); // PUBCOMP
                            if (pp != null) handlePublish(pp.topic(), pp.payload(), pp.retain());
                        }
                        case 8 -> { // SUBSCRIBE
                            int id = r.u16();
                            ByteArrayOutputStream ack = new ByteArrayOutputStream();
                            ack.write(id >> 8); ack.write(id & 0xFF);
                            List<String> added = new ArrayList<>();
                            while (r.more()) {
                                String f = r.str();
                                r.u8();
                                filters.add(f);
                                added.add(f);
                                ack.write(0); // QoS 0
                            }
                            Mqtt.write(out, 0x90, ack.toByteArray());
                            log("SUBSCRIBE " + added + " <- " + clientId);
                            for (var e : retained.entrySet())
                                for (String f : added)
                                    if (Mqtt.matches(f, e.getKey())) {
                                        Mqtt.write(out, 0x31, publishBody(e.getKey(), e.getValue()));
                                        break;
                                    }
                        }
                        case 10 -> { // UNSUBSCRIBE
                            int id = r.u16();
                            while (r.more()) filters.remove(r.str());
                            Mqtt.write(out, 0xB0, new byte[]{(byte) (id >> 8), (byte) id});
                        }
                        case 12 -> Mqtt.write(out, 0xD0, new byte[0]); // PINGREQ
                        case 14 -> { cleanDisconnect = true; return; }   // DISCONNECT
                        default -> {}
                    }
                }
            } catch (IOException e) {
                // client dong ket noi / timeout
            } finally {
                if (!cleanDisconnect && willFlag && willTopic != null) {
                    log("LWT PUBLISH " + willTopic + " <- " + clientId);
                    handlePublish(willTopic, willPayload, willRetain);
                }
                log("DISCONNECT: " + clientId);
                close();
            }
        }
    }
}
