package lab.storage;

import java.nio.ByteBuffer;
import static java.nio.charset.StandardCharsets.UTF_8;

// Legacy row keys were UTF-8. 0xff cannot occur in a valid UTF-8 key.
final class RocksKey {
    static final byte[] VERSION = {(byte) 0xff, 1};
    static byte[] schema(long id) { return ByteBuffer.allocate(9).put((byte) 1).putLong(id).array(); }
    static byte[] row(long table, String id) {
        byte[] bytes = id.getBytes(UTF_8);
        return ByteBuffer.allocate(9 + bytes.length).put((byte) 2).putLong(table).put(bytes).array();
    }
}
