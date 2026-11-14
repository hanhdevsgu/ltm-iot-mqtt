import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import java.nio.charset.StandardCharsets;

/**
 * Client PUB su dung thu vien Eclipse Paho: gui nguong nhiet do toi ESP32 (esp32/threshold/set).
 *   java -cp ".;lib/*" PublisherCli 20
 *   java -cp ".;lib/*" PublisherCli 20 26.137.208.58
 */
public class PublisherCli {
    public static void main(String[] a) throws Exception {
        if (a.length == 0) {
            System.out.println("Dung: java -cp \".;lib/*\" PublisherCli <nguong> [hostBroker]");
            return;
        }
        double v = Double.parseDouble(a[0]);
        if (v <= -40 || v >= 80) {
            System.out.println("Nguong phai nam trong khoang -40..80");
            return;
        }
        String host = a.length > 1 ? a[1] : "localhost";
        int port = a.length > 2 ? Integer.parseInt(a[2]) : 1883;
        String brokerUrl = "tcp://" + host + ":" + port;

        try (MqttClient client = new MqttClient(brokerUrl, "java-pub-" + System.nanoTime() % 10000, new MemoryPersistence())) {
            MqttConnectOptions opts = new MqttConnectOptions();
            opts.setCleanSession(true);
            client.connect(opts);

            MqttMessage msg = new MqttMessage(String.valueOf(v).getBytes(StandardCharsets.UTF_8));
            msg.setQos(1);
            msg.setRetained(true);
            client.publish("esp32/threshold/set", msg);

            System.out.println("Da gui nguong = " + v + " toi " + brokerUrl);
            client.disconnect();
        }
    }
}
