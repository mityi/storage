package lab.storage;

import java.util.BitSet;
import lab.Row;
import lab.Value;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.*;

import static java.nio.charset.StandardCharsets.UTF_8;

// Physical slots are append-only. A clear bit hides the entire row from scans.
final class ArrowBatch implements AutoCloseable {
    static final int CAPACITY = 1024;
    private final BitSet liveRows = new BitSet(CAPACITY);
    private final VectorSchemaRoot root;
    private final Bounds[] bounds;
    private boolean imported;

    boolean mayMatch(int column, lab.Condition filter) {
        // IPC batches do not carry MiniDB statistics.
        return imported || bounds[column].mayMatch(filter);
    }

    ArrowBatch(BufferAllocator memory, Schema schema) {
        root = VectorSchemaRoot.create(schema, memory);
        bounds = new Bounds[schema.getFields().size()];
        java.util.Arrays.setAll(bounds, i -> new Bounds());
    }

    int physicalCount() { return root.getRowCount(); }
    int liveCount() { return liveRows.cardinality(); }

    boolean isFull() { return root.getRowCount() >= CAPACITY; }
    void invalidate(int i) { liveRows.clear(i); }
    int nextLive(int start) { return liveRows.nextSetBit(start); }

    int append(Row row) {
        if (isFull()) throw new IllegalStateException("Batch is full");
        int i = root.getRowCount();
        bounds[0].include(Value.newBuilder().setText(row.getId()).build());
        ((VarCharVector) root.getVector(0)).setSafe(i, row.getIdBytes().toByteArray());
        for (int c = 1; c < root.getFieldVectors().size(); c++) {
            var vector = root.getVector(c);
            var value = row.getFieldsOrThrow(vector.getName());
            bounds[c].include(value);
            switch (vector) {
                case VarCharVector v -> v.setSafe(i, value.getTextBytes().toByteArray());
                case IntVector v -> v.setSafe(i, value.getInteger());
                case Float8Vector v -> v.setSafe(i, value.getDecimal());
                case BitVector v -> v.setSafe(i, value.getFlag() ? 1 : 0);
                default -> throw new IllegalStateException("Unsupported vector");
            }
        }
        root.setRowCount(i + 1);
        liveRows.set(i);
        return i;
    }

    Row read(int i) {
        var ids = (VarCharVector) root.getVector(0);
        var row = Row.newBuilder().setId(new String(ids.get(i), UTF_8));
        for (int c = 1; c < root.getFieldVectors().size(); c++) {
            var vector = root.getVector(c);
            var value = Value.newBuilder();
            switch (vector) {
                case VarCharVector v -> value.setText(new String(v.get(i), UTF_8));
                case IntVector v -> value.setInteger(v.get(i));
                case Float8Vector v -> value.setDecimal(v.get(i));
                case BitVector v -> value.setFlag(v.get(i) == 1);
                default -> throw new IllegalStateException("Unsupported vector");
            }
            row.putFields(vector.getName(), value.build());
        }
        return row.build();
    }

    // Borrowed for synchronous IPC. The caller must not modify or close the root.
    VectorSchemaRoot vectors() { return root; }

    // A compact snapshot contains only live rows. Retain the reader's buffers
    // before it advances to the next batch.
    void loadDense(VectorSchemaRoot source) {
        if (!root.getSchema().equals(source.getSchema()) || physicalCount() != 0 || source.getRowCount() > CAPACITY)
            throw new IllegalArgumentException("Expected an empty target and one batch");
        try (var record = new VectorUnloader(source).getRecordBatch()) {
            new VectorLoader(root).load(record);
        }
        imported = true;
        liveRows.set(0, physicalCount());
    }

    public void close() { root.close(); }
}
