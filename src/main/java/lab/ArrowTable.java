package lab;

import com.google.protobuf.ByteString;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Map;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;

import static java.nio.charset.StandardCharsets.UTF_8;

// IDs locate rows in four off-heap columns. The caller serializes access.
final class ArrowTable implements AutoCloseable {
    private final Map<String, Integer> positions = new HashMap<>();
    private final RootAllocator memory = new RootAllocator();
    private final VarCharVector names = new VarCharVector("name", memory);
    private final IntVector counts = new IntVector("count", memory);
    private final Float8Vector prices = new Float8Vector("price", memory);
    private final BitVector flags = new BitVector("active", memory);
    private final VectorSchemaRoot batch = VectorSchemaRoot.of(names, counts, prices, flags);

    String name(int i) { return new String(names.get(i), UTF_8); }
    int count(int i) { return counts.get(i); }
    double price(int i) { return prices.get(i); }
    boolean active(int i) { return flags.get(i) == 1; }

    Row find(String id) {
        Integer i = positions.get(id);
        return i == null ? null : read(id, i);
    }

    private Row read(String id, int i) {
        return Row.newBuilder().setId(id).setName(name(i)).setCount(count(i))
                .setPrice(price(i)).setActive(active(i)).build();
    }

    SelectResult select(SelectRow query) {
        var matches = Filters.compile(query, this);
        var rows = new ArrayList<Row>();
        // Only the index knows which version of each ID is current.
        positions.forEach((id, i) -> {
            if (matches.test(i)) rows.add(read(id, i));
        });
        // Preserve the original RocksDB ordering without reading disk.
        rows.sort(Comparator.comparing(Row::getIdBytes, ByteString.unsignedLexicographicalComparator()));
        return SelectResult.newBuilder().addAllRows(rows).build();
    }

    void put(Row row) {
        // Append variable-length replacements so later string offsets stay valid.
        // Publishing the new position makes the old slot invisible to both reads.
        int i = batch.getRowCount();
        names.setSafe(i, row.getName().getBytes(UTF_8));
        counts.setSafe(i, row.getCount());
        prices.setSafe(i, row.getPrice());
        flags.setSafe(i, row.getActive() ? 1 : 0);
        batch.setRowCount(i + 1);
        positions.put(row.getId(), i);
    }

    public void close() {
        batch.close();
        memory.close();
    }
}
