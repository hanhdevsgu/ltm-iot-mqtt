/**
 * Client PUB: gui nguong nhiet do toi ESP32 (topic esp32/threshold/set).
 *   java PublisherCli 35                -> dat nguong 35 do C
 *   java PublisherCli 35 192.168.1.10   -> broker o may khac
 */
public class PublisherCli {
    public static void main(String[] a) throws Exception {
        if (a.length == 0) {
            System.out.println("Dung: java PublisherCli <nguong> [hostBroker]");
            return;
        }
        double v = Double.parseDouble(a[0]);
        if (v <= -40 || v >= 80) {
            System.out.println("Nguong phai nam trong khoang -40..80");
            return;
        }
        String host = a.length > 1 ? a[1] : "localhost";
        try (MqttClientLite c = new MqttClientLite(host, 1883, "java-pub-" + System.nanoTime() % 10000, null)) {
            c.publish("esp32/threshold/set", String.valueOf(v), true);
            System.out.println("Da gui nguong = " + v);
            Thread.sleep(300);
        }
    }
}
