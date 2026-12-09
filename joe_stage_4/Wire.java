import java.io.*;
import java.nio.charset.StandardCharsets;

/** Line-based wire helpers (same text-line style as Stage 3): every control message is one "\n"-terminated line. */
final class Wire {
    private Wire() {}

    static void writeLine(OutputStream out, String s) throws IOException {
        out.write((s + "\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1 && b != '\n') {
            if (b != '\r') buf.write(b);
        }
        if (b == -1 && buf.size() == 0) throw new EOFException("Connection closed.");
        return new String(buf.toByteArray(), StandardCharsets.UTF_8);
    }

    static byte[] readBytes(InputStream in, int n) throws IOException {
        if (n < 0 || n > 10 * 1024) throw new IOException("Invalid chunk size: " + n);
        byte[] data = new byte[n];
        new DataInputStream(in).readFully(data);
        return data;
    }
}
