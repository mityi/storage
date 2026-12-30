package lab.storage;

import java.util.*;
import lab.*;
import lab.domain.RowRules;
import org.apache.arrow.memory.util.ByteFunctionHelpers;
import org.apache.arrow.vector.*;

import static java.nio.charset.StandardCharsets.UTF_8;

// References are valid only while Store holds the query lock.
final class Page {
    private record Slot(ArrowBatch batch, int row) {
        FieldVector vector(int column) { return batch.vectors().getVector(column); }

        int compareId(Slot other) {
            var a = (VarCharVector) vector(0);
            var b = (VarCharVector) other.vector(0);
            return ByteFunctionHelpers.compare(
                    a.getDataBuffer(), a.getStartOffset(row), a.getEndOffset(row),
                    b.getDataBuffer(), b.getStartOffset(other.row), b.getEndOffset(other.row));
        }
    }

    private static Comparator<Slot> ordering(TableSchema schema, SelectRequest request) {
        Comparator<Slot> result = (a, b) -> 0;
        for (Order key : request.getOrderList()) {
            int c = RowRules.column(schema, key.getField());
            Comparator<Slot> column = switch (schema.getFields(c).getType()) {
                case INT -> Comparator.comparingInt(s -> ((IntVector)s.vector(c)).get(s.row));
                case DOUBLE -> Comparator.comparingDouble(s -> ((Float8Vector)s.vector(c)).get(s.row));
                case BOOLEAN -> Comparator.comparingInt(s -> ((BitVector)s.vector(c)).get(s.row));
                case STRING -> c == 0 ? Slot::compareId :
                        Comparator.comparing(s -> new String(((VarCharVector)s.vector(c)).get(s.row), UTF_8));
                default -> throw new IllegalArgumentException("Unknown type");
            };
            result = result.thenComparing(key.getDirection() == Order.Direction.DESC ? column.reversed() : column);
        }
        return result.thenComparing(Slot::compareId);
    }

    static SelectResult read(TableSchema schema, SelectRequest request, List<BatchScanner.Hits> hits) {
        var order = ordering(schema, request);
        var limit = request.getLimit();
        long k = limit.hasCount() ? (long) limit.getOffset() + limit.getCount() : Long.MAX_VALUE;
        // The worst retained slot is always at the head. Never preallocate a client-supplied K.
        var best = new PriorityQueue<>(order.reversed());
        for (var hit : hits) {
            var bits = hit.rows();
            for (int i = bits.nextSetBit(0); i >= 0; i = bits.nextSetBit(i + 1)) {
                var slot = new Slot(hit.batch(), i);
                if (best.size() < k) best.add(slot);
                else if (order.compare(slot, best.element()) < 0) {
                    best.remove();
                    best.add(slot);
                }
            }
        }
        // Poll backwards, leaving the skipped prefix in the heap.
        Row[] page = new Row[Math.max(0, best.size() - limit.getOffset())];
        for (int i = page.length - 1; i >= 0; i--) {
            var slot = best.remove();
            page[i] = slot.batch.read(slot.row);
        }
        return SelectResult.newBuilder().addAllRows(Arrays.asList(page)).build();
    }
}
