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
        var order = ordering(query);
        var limit = query.getLimit();
        if (limit.getOffset() < 0 || limit.getCount() < 0)
            throw new IllegalArgumentException("Limit count and offset must be nonnegative");
        if (limit.hasCount() && limit.getCount() == 0) return SelectResult.getDefaultInstance();

        var rows = new ArrayList<Row>();
        // Only the index knows which version of each ID is current.
        positions.forEach((id, i) -> {
            if (matches.test(i)) rows.add(read(id, i));
        });
        // A page is meaningful only after all matching rows are ordered.
        rows.sort(order);
        int start = Math.min(limit.getOffset(), rows.size());
        int remaining = rows.size() - start;
        int count = limit.hasCount() ? Math.min(limit.getCount(), remaining) : remaining;
        return SelectResult.newBuilder().addAllRows(rows.subList(start, start + count)).build();
    }

    private static Comparator<Row> ordering(SelectRow query) {
        Comparator<Row> byId = Comparator.comparing(Row::getIdBytes,
                ByteString.unsignedLexicographicalComparator());
        if (query.getOrderCount() == 0) return byId;

        Comparator<Row> result = (a, b) -> 0;
        for (Order order : query.getOrderList()) {
            Comparator<Row> column = switch (order.getField()) {
                case ID -> byId;
                case NAME -> Comparator.comparing(Row::getName);
                case COUNT -> Comparator.comparingInt(Row::getCount);
                case PRICE -> Comparator.comparingDouble(Row::getPrice);
                case ACTIVE -> Comparator.comparing(Row::getActive);
                case UNRECOGNIZED -> throw new IllegalArgumentException("Unknown order field");
            };
            result = result.thenComparing(switch (order.getDirection()) {
                case ASC -> column;
                case DESC -> column.reversed();
                case UNRECOGNIZED -> throw new IllegalArgumentException("Unknown order direction");
            });
        }
        // Equal sort keys must have a stable order across pages and restarts.
        return result.thenComparing(byId);
    }

    void delete(String id) {
        // Both Get and Select use this index. Restart reclaims the old slot.
        positions.remove(id);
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
