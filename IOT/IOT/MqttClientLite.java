import java.io.*;
import java.net.Socket;

/** MQTT client toi gian dung chung cho Publisher va Subscriber. */
public class MqttClientLite implements Closeable {
    public interface Handler { void onMessage(String topic, byte[] payload); }

    private final Socket sock;
    private final DataInputStream in;
    private final OutputStream out;
    private final Handler handler;
    private int packetId = 1;

    public MqttClientLite(String host, int port, String clientId, Handler handler) throws IOException {
        this.handler = handler;
        sock = new Socket(host, port);
        in = new DataInputStream(new BufferedInputStream(sock.getInputStream()));
        out = new BufferedOutputStream(sock.getOutputStream());

        ByteArrayOutputStream b = new ByteArrayOutputStream();
        Mqtt.str(b, "MQTT");
        b.write(4);          // MQTT 3.1.1
        b.write(2);          // clean session
        b.write(0); b.write(60); // keepalive 60s
        Mqtt.str(b, clientId);
        Mqtt.write(out, 0x10, b.toByteArray());

        Mqtt.Packet ack = Mqtt.read(in);
        if (ack.type != 2 || ack.body[1] != 0) throw new IOException("CONNACK that bai");

        Thread reader = new Thread(this::readLoop, "mqtt-reader");
        reader.setDaemon(true);
        reader.start();

        Thread ping = new Thread(() -> {
            try {
                while (!sock.isClosed()) {
                    Thread.sleep(30_000);
                    Mqtt.write(out, 0xC0, new byte[0]);
                }
            } catch (Exception ignored) {}
        }, "mqtt-ping");
        ping.setDaemon(true);
        ping.start();
    }

    private void readLoop() {
        try {
            while (true) {
                Mqtt.Packet p = Mqtt.read(in);
                if (p.type == 3 && handler != null) {
                    Mqtt.Reader r = new Mqtt.Reader(p.body);
                    String topic = r.str();
                    if (((p.flags >> 1) & 3) > 0) r.u16();
                    handler.onMessage(topic, r.rest());
                }
            }
        } catch (IOException e) {
            if (!sock.isClosed()) System.err.println("Mat ket noi broker: " + e.getMessage());
        }
    }

    public void subscribe(String filter) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        int id = packetId++;
        b.write(id >> 8); b.write(id & 0xFF);
        Mqtt.str(b, filter);
        b.write(0);
        Mqtt.write(out, 0x82, b.toByteArray());
    }

    public void publish(String topic, String payload, boolean retain) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        Mqtt.str(b, topic);
        byte[] p = payload.getBytes("UTF-8");
        b.write(p, 0, p.length);
        Mqtt.write(out, 0x30 | (retain ? 1 : 0), b.toByteArray());
    }

    @Override public void close() {
        try { Mqtt.write(out, 0xE0, new byte[0]); sock.close(); } catch (IOException ignored) {}
    }
}
