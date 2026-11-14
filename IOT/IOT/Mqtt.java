import java.io.*;
import java.nio.charset.StandardCharsets;

/** Ham tien ich ma hoa/giai ma goi tin MQTT 3.1.1. */
final class Mqtt {
    static final class Packet {
        int type, flags;
        byte[] body;
    }

    /** Doc 1 goi tin MQTT tu stream. */
    static Packet read(DataInputStream in) throws IOException {
        int b = in.readUnsignedByte();
        int len = 0, mult = 1, d, n = 0;
        do {
            d = in.readUnsignedByte();
            len += (d & 127) * mult;
            mult *= 128;
        } while ((d & 128) != 0 && ++n < 4);
        Packet p = new Packet();
        p.type = b >> 4;
        p.flags = b & 0x0F;
        p.body = new byte[len];
        in.readFully(p.body);
        return p;
    }

    /** Ghi 1 goi tin (header byte + remaining length + body). */
    static void write(OutputStream out, int header, byte[] body) throws IOException {
        synchronized (out) {
            out.write(header);
            int len = body.length;
            do {
                int d = len % 128;
                len /= 128;
                if (len > 0) d |= 128;
                out.write(d);
            } while (len > 0);
            out.write(body);
            out.flush();
        }
    }

    static void str(ByteArrayOutputStream b, String s) {
        byte[] x = s.getBytes(StandardCharsets.UTF_8);
        b.write(x.length >> 8);
        b.write(x.length & 0xFF);
        b.write(x, 0, x.length);
    }

    /** Doc tuan tu tren mang byte. */
    static final class Reader {
        final byte[] d;
        int pos;
        Reader(byte[] d) { this.d = d; }
        int u8() { return d[pos++] & 0xFF; }
        int u16() { return (u8() << 8) | u8(); }
        String str() {
            int n = u16();
            String s = new String(d, pos, n, StandardCharsets.UTF_8);
            pos += n;
            return s;
        }
        byte[] rest() {
            byte[] r = new byte[d.length - pos];
            System.arraycopy(d, pos, r, 0, r.length);
            pos = d.length;
            return r;
        }
        boolean more() { return pos < d.length; }
    }

    /** Kiem tra topic co khop filter (ho tro + va #) khong. */
    static boolean matches(String filter, String topic) {
        String[] f = filter.split("/", -1), t = topic.split("/", -1);
        for (int i = 0; i < f.length; i++) {
            if (f[i].equals("#")) return true;
            if (i >= t.length) return false;
            if (!f[i].equals("+") && !f[i].equals(t[i])) return false;
        }
        return f.length == t.length;
    }
}
