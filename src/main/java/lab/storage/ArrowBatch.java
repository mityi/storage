package lab.storage;

import java.util.BitSet;
import lab.Row;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.*;

import static java.nio.charset.StandardCharsets.UTF_8;

// Physical slots are append-only. A clear bit hides the entire row from scans.
final class ArrowBatch implements AutoCloseable {
    static final int CAPACITY = 1024;
    private final BitSet liveRows = new BitSet(CAPACITY);
    private final VarCharVector ids;
    private final VarCharVector names;
    private final IntVector counts;
    private final Float8Vector prices;
    private final BitVector flags;
    private final VectorSchemaRoot root;

    ArrowBatch(BufferAllocator memory) {
        ids = new VarCharVector("id", memory);
        names = new VarCharVector("name", memory);
        counts = new IntVector("count", memory);
        prices = new Float8Vector("price", memory);
        flags = new BitVector("active", memory);
        root = VectorSchemaRoot.of(ids, names, counts, prices, flags);
    }

    int physicalCount() { return root.getRowCount(); }
    int liveCount() { return liveRows.cardinality(); }

    boolean isFull() { return root.getRowCount() >= CAPACITY; }
    void invalidate(int i) { liveRows.clear(i); }
    int nextLive(int start) { return liveRows.nextSetBit(start); }

    int append(Row row) {
        if (isFull()) throw new IllegalStateException("Batch is full");
        int i = root.getRowCount();
        ids.setSafe(i, row.getIdBytes().toByteArray());
        names.setSafe(i, row.getNameBytes().toByteArray());
        counts.setSafe(i, row.getCount());
        prices.setSafe(i, row.getPrice());
        flags.setSafe(i, row.getActive() ? 1 : 0);
        root.setRowCount(i + 1);
        liveRows.set(i);
        return i;
    }

    String name(int i) { return new String(names.get(i), UTF_8); }
    int count(int i) { return counts.get(i); }
    double price(int i) { return prices.get(i); }
    boolean active(int i) { return flags.get(i) == 1; }

    Row read(int i) {
        return Row.newBuilder().setId(new String(ids.get(i), UTF_8))
                .setName(name(i)).setCount(count(i)).setPrice(price(i))
                .setActive(active(i)).build();
    }

    // Borrowed for synchronous IPC. The caller must not modify or close the root.
    VectorSchemaRoot vectors() { return root; }

    // A compact snapshot contains only live rows. Retain the reader's buffers
    // before it advances to the next batch.
    void loadDense(VectorSchemaRoot source) {
        if (physicalCount() != 0 || source.getRowCount() > CAPACITY)
            throw new IllegalArgumentException("Expected an empty target and one batch");
        try (var record = new VectorUnloader(source).getRecordBatch()) {
            new VectorLoader(root).load(record);
        }
        liveRows.set(0, physicalCount());
    }

    public void close() { root.close(); }
}
