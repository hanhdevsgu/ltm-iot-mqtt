import com.sun.net.httpserver.HttpServer;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.regex.*;

/**
 * Client SUB (Eclipse Paho) + Web server.
 * Nhan du lieu tu esp32/dht22/data & sensor/data, hien thi tren http://localhost:8080
 *   java -cp ".;lib/*" SubscriberWeb [brokerHost] [brokerPort] [webPort]
 */
public class SubscriberWeb {
    static final String TOPIC_DATA = "esp32/dht22/data";
    static final String TOPIC_SENSOR = "sensor/data";
    static final String TOPIC_THRESHOLD = "esp32/threshold/set";
    static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    record Rec(long id, long epochMs, String time, String raw, Double t, Double h, Double th, Boolean led) {}

    static final LinkedList<Rec> records = new LinkedList<>();
    static long counter = 0;
    static MqttClient mqtt;

    static Double find(String json, String... keys) {
        for (String key : keys) {
            Matcher m = Pattern.compile("\"" + key + "\"\\s*:\\s*(-?[0-9]+(?:\\.[0-9]+)?)").matcher(json);
            if (m.find()) return Double.valueOf(m.group(1));
        }
        return null;
    }

    static Boolean findBool(String json, String key) {
        Matcher m = Pattern.compile("\"" + key + "\"\\s*:\\s*(true|false)").matcher(json);
        return m.find() ? Boolean.valueOf(m.group(1)) : null;
    }

    static synchronized void add(String topic, byte[] payload) {
        String raw = new String(payload, StandardCharsets.UTF_8);
        long now = System.currentTimeMillis();
        String time = FMT.format(LocalDateTime.ofInstant(Instant.ofEpochMilli(now), ZoneId.systemDefault()));
        Rec r = new Rec(++counter, now, time, raw,
                find(raw, "temperature", "temp"),
                find(raw, "humidity", "hum"),
                find(raw, "threshold"),
                findBool(raw, "led"));
        records.addFirst(r);
        while (records.size() > 200) records.removeLast();
        System.out.println("[" + time + "] " + topic + " -> " + raw);
    }

    static String num(Double d) { return d == null ? "null" : d.toString(); }

    static synchronized String toJson() {
        StringBuilder sb = new StringBuilder("{\"records\":[");
        boolean first = true;
        for (Rec r : records) {
            if (!first) sb.append(',');
            first = false;
            sb.append("{\"id\":").append(r.id)
              .append(",\"epochMs\":").append(r.epochMs)
              .append(",\"time\":\"").append(r.time).append('"')
              .append(",\"temperature\":").append(num(r.t))
              .append(",\"humidity\":").append(num(r.h))
              .append(",\"threshold\":").append(num(r.th))
              .append(",\"led\":").append(r.led == null ? "null" : r.led)
              .append(",\"raw\":\"").append(r.raw.replace("\\", "\\\\").replace("\"", "\\\"")).append("\"}");
        }
        return sb.append("]}").toString();
    }

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 1883;
        int webPort = args.length > 2 ? Integer.parseInt(args[2]) : 8080;
        String brokerUrl = "tcp://" + host + ":" + port;

        mqtt = new MqttClient(brokerUrl, "java-sub-web-" + (System.nanoTime() % 10000), new MemoryPersistence());
        MqttConnectOptions opts = new MqttConnectOptions();
        opts.setAutomaticReconnect(true);
        opts.setCleanSession(true);

        mqtt.setCallback(new MqttCallbackExtended() {
            @Override public void connectComplete(boolean reconnect, String serverURI) {
                try {
                    mqtt.subscribe(new String[]{TOPIC_DATA, TOPIC_SENSOR}, new int[]{0, 0});
                    System.out.println((reconnect ? "Da ket noi lai " : "Da SUB ") + TOPIC_DATA + " & " + TOPIC_SENSOR + " tai " + serverURI);
                } catch (MqttException e) {
                    System.err.println("Loi subscribe: " + e.getMessage());
                }
            }
            @Override public void connectionLost(Throwable cause) {
                System.err.println("Mat ket noi broker: " + (cause != null ? cause.getMessage() : "unknown"));
            }
            @Override public void messageArrived(String topic, MqttMessage message) {
                add(topic, message.getPayload());
            }
            @Override public void deliveryComplete(IMqttDeliveryToken token) {}
        });

        mqtt.connect(opts);

        HttpServer http = HttpServer.create(new InetSocketAddress(webPort), 0);
        http.createContext("/", ex -> {
            byte[] b = PAGE.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
            ex.sendResponseHeaders(200, b.length);
            try (OutputStream o = ex.getResponseBody()) { o.write(b); }
        });
        http.createContext("/api/data", ex -> {
            byte[] b = toJson().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            ex.sendResponseHeaders(200, b.length);
            try (OutputStream o = ex.getResponseBody()) { o.write(b); }
        });
        http.createContext("/api/threshold", ex -> {
            int code = 200;
            String msg = "OK";
            try {
                String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).trim();
                double v = Double.parseDouble(body);
                if (v <= -40 || v >= 80) throw new NumberFormatException();
                MqttMessage m = new MqttMessage(String.valueOf(v).getBytes(StandardCharsets.UTF_8));
                m.setQos(1);
                m.setRetained(true);
                mqtt.publish(TOPIC_THRESHOLD, m);
                System.out.println("Da PUB nguong " + v + " -> " + TOPIC_THRESHOLD);
            } catch (NumberFormatException e) {
                code = 400;
                msg = "Nguong khong hop le (-40..80)";
            } catch (Exception e) {
                code = 503;
                msg = "Mat ket noi Broker: " + e.getMessage();
            }
            byte[] b = msg.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(code, b.length);
            try (OutputStream o = ex.getResponseBody()) { o.write(b); }
        });
        http.start();
        System.out.println("Mo web: http://localhost:" + webPort);
    }

    static final String PAGE = """
<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ESP32 DHT22 - MQTT Monitor</title>
<style>
  body{font-family:system-ui,Arial,sans-serif;margin:0;background:#f3f5f9;color:#1d2433}
  header{background:#1f2a44;color:#fff;padding:16px 24px}
  header h1{margin:0;font-size:20px}
  main{max-width:960px;margin:20px auto;padding:0 16px}
  .cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px}
  .card{background:#fff;border-radius:10px;padding:16px;box-shadow:0 1px 3px rgba(0,0,0,.1)}
  .card .l{font-size:13px;color:#667}
  .card .v{font-size:32px;font-weight:700;margin-top:4px}
  .card .t{font-size:12px;color:#889;margin-top:6px}
  .panel{background:#fff;border-radius:10px;padding:16px;margin-top:16px;box-shadow:0 1px 3px rgba(0,0,0,.1)}
  canvas{width:100%;height:200px}
  table{width:100%;border-collapse:collapse;font-size:14px}
  th,td{padding:8px 10px;text-align:left;border-bottom:1px solid #e6e9f0}
  th{background:#f0f2f8;position:sticky;top:0}
  .scroll{max-height:360px;overflow:auto}
  .hot{color:#d13b3b;font-weight:600}
  input{padding:8px;border:1px solid #bbc;border-radius:6px;width:90px}
  button{padding:8px 14px;border:0;border-radius:6px;background:#2d6cdf;color:#fff;cursor:pointer}
  #status{font-size:13px;margin-left:8px}
</style>
</head>
<body>
<header><h1>ESP32 DHT22 &mdash; MQTT Monitor</h1></header>
<main>
  <div class="cards">
    <div class="card"><div class="l">Nhiệt độ</div><div class="v" id="t">--</div><div class="t" id="tt"></div></div>
    <div class="card"><div class="l">Độ ẩm</div><div class="v" id="h">--</div><div class="t" id="ht"></div></div>
    <div class="card"><div class="l">Ngưỡng</div><div class="v" id="th">--</div><div class="t" id="led"></div></div>
    <div class="card"><div class="l">Nhận lần cuối lúc</div><div class="v" style="font-size:18px" id="last">Chưa có dữ liệu</div><div class="t" id="cnt"></div></div>
  </div>

  <div class="panel">
    <b>Đặt ngưỡng nhiệt độ (°C)</b>&nbsp;
    <input id="thIn" type="number" step="0.5" value="30">
    <button onclick="setTh()">Gửi</button><span id="status"></span>
  </div>

  <div class="panel"><b>Biểu đồ nhiệt độ / độ ẩm</b><canvas id="chart" width="900" height="200"></canvas></div>

  <div class="panel">
    <b>Lịch sử dữ liệu nhận được</b>
    <div class="scroll"><table>
      <thead><tr><th>#</th><th>Thời gian nhận</th><th>Nhiệt độ (°C)</th><th>Độ ẩm (%)</th><th>Ngưỡng (°C)</th></tr></thead>
      <tbody id="rows"></tbody>
    </table></div>
  </div>
</main>
<script>
async function load(){
  try{
    const res = await fetch('/api/data'); const d = await res.json(); const r = d.records;
    document.getElementById('cnt').textContent = 'Đã nhận ' + (r.length ? r[0].id : 0) + ' gói';
    if(r.length){
      const x = r[0];
      document.getElementById('t').textContent = x.temperature + ' °C';
      document.getElementById('h').textContent = x.humidity + ' %';
      document.getElementById('th').textContent = (x.threshold ?? '--') + ' °C';
      document.getElementById('tt').textContent = 'Nhận lúc ' + x.time;
      document.getElementById('ht').textContent = 'Nhận lúc ' + x.time;
      document.getElementById('last').textContent = x.time;
      const ledOn = x.led !== null ? x.led : (x.threshold !== null && x.temperature >= x.threshold);
      document.getElementById('led').textContent = ledOn ? 'LED đang BẬT' : 'LED đang TẮT';
    }
    document.getElementById('rows').innerHTML = r.map(x =>
      '<tr><td>'+x.id+'</td><td>'+x.time+'</td><td class="'+(x.temperature>=x.threshold?'hot':'')+'">'+x.temperature+'</td><td>'+x.humidity+'</td><td>'+x.threshold+'</td></tr>').join('');
    draw(r.slice(0,60).reverse());
  }catch(e){}
}
function draw(r){
  const c = document.getElementById('chart'), g = c.getContext('2d');
  g.clearRect(0,0,c.width,c.height);
  if(r.length < 2) return;
  const all = r.flatMap(x => [x.temperature, x.humidity]);
  const min = Math.min(...all)-2, max = Math.max(...all)+2;
  const X = i => 30 + i*(c.width-40)/(r.length-1), Y = v => c.height-20-(v-min)*(c.height-40)/(max-min);
  g.strokeStyle='#ddd'; g.fillStyle='#889'; g.font='11px sans-serif';
  for(let i=0;i<=4;i++){const v=min+(max-min)*i/4,y=Y(v);g.beginPath();g.moveTo(30,y);g.lineTo(c.width-10,y);g.stroke();g.fillText(v.toFixed(0),2,y+4);}
  const line=(key,col)=>{g.strokeStyle=col;g.lineWidth=2;g.beginPath();r.forEach((x,i)=>i?g.lineTo(X(i),Y(x[key])):g.moveTo(X(i),Y(x[key])));g.stroke();};
  line('temperature','#d13b3b'); line('humidity','#2d6cdf');
  g.fillStyle='#d13b3b'; g.fillText('Nhiệt độ',40,12); g.fillStyle='#2d6cdf'; g.fillText('Độ ẩm',100,12);
}
async function setTh(){
  const v = document.getElementById('thIn').value;
  const res = await fetch('/api/threshold',{method:'POST',body:v});
  document.getElementById('status').textContent = res.ok ? ' Đã gửi ngưỡng ' + v : ' ' + await res.text();
  if(res.ok){
    const sc = document.querySelector('.scroll');
    if(sc) sc.scrollTop = 0;
    setTimeout(load, 250);
  }
}
load(); setInterval(load, 1000);
</script>
</body>
</html>
""";
}
