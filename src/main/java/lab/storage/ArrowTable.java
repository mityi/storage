package lab.storage;

import com.google.protobuf.ByteString;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import lab.CompactionConfig;
import lab.CompactionResult;
import lab.Order;
import lab.Row;
import lab.SelectResult;
import lab.SelectRow;
import lab.TableStats;
import org.apache.arrow.memory.RootAllocator;

// Store holds the lock across changes to the index and live-row bitmaps.
final class ArrowTable implements AutoCloseable {
    private final RootAllocator memory = new RootAllocator();
    // IDs stay stable when a batch in the middle is removed.
    private LinkedHashMap<Integer, ArrowBatch> batches = new LinkedHashMap<>();
    private int nextId;
    private Map<String, RowPointer> positions = new HashMap<>();

    Row find(String id) {
        RowPointer p = positions.get(id);
        return p == null ? null : batches.get(p.batchId()).read(p.rowIndex());
    }

    void put(Row row) {
        RowPointer current = append(batches, row);
        RowPointer previous = positions.put(row.getId(), current);
        invalidate(previous);
    }

    private RowPointer append(LinkedHashMap<Integer, ArrowBatch> target, Row row) {
        if (target.isEmpty() || target.lastEntry().getValue().isFull()) {
            target.put(nextId++, new ArrowBatch(memory));
        }
        var tail = target.lastEntry();
        return new RowPointer(tail.getKey(), tail.getValue().append(row));
    }

    TableStats stats() {
        long physical = 0;
        for (var batch : batches.values()) physical += batch.physicalCount();
        long obsolete = physical - positions.size();
        return TableStats.newBuilder().setBatchCount(batches.size()).setLiveRows(positions.size())
                .setPhysicalRows(physical).setObsoleteRows(obsolete)
                .setFragmentation(physical == 0 ? 0 : (double) obsolete / physical)
                .setAllocatedBytes(memory.getAllocatedMemory()).build();
    }

    void compact(CompactionConfig config, CompactionResult.Builder report) {
        var sources = new LinkedHashMap<Integer, ArrowBatch>();
        for (var entry : batches.entrySet()) {
            var batch = entry.getValue();
            // Leave a partially filled writer alone unless it is completely dead.
            int live = batch.liveCount();
            if (live > 0 && !batch.isFull() && entry.getKey().equals(batches.lastEntry().getKey())) continue;
            int obsolete = batch.physicalCount() - live;
            if (obsolete >= config.getMinObsoleteRatio() * batch.physicalCount()) {
                sources.put(entry.getKey(), batch);
                if (sources.size() == config.getMaxBatches()) break;
            }
        }
        if (sources.isEmpty()) return;
        report.setSourceBatches(sources.size());

        // Stage fresh vectors and a shallow index copy. No current slot is changed
        // until all copies succeed, so a failed allocation leaves reads intact.
        var replacements = new LinkedHashMap<Integer, ArrowBatch>();
        var newPositions = new HashMap<>(positions);
        var next = new LinkedHashMap<Integer, ArrowBatch>();
        long copied = 0;
        try {
            for (var entry : sources.entrySet()) {
                var batch = entry.getValue();
                for (int i = batch.nextLive(0); i >= 0; i = batch.nextLive(i + 1)) {
                    Row row = batch.read(i);
                    var old = newPositions.put(row.getId(), append(replacements, row));
                    if (!new RowPointer(entry.getKey(), i).equals(old))
                        throw new IllegalStateException("Arrow index and bitmap disagree");
                    copied++;
                }
            }
            // Keep the existing writable tail last.
            next.putAll(replacements);
            batches.forEach((id, batch) -> {
                if (!sources.containsKey(id)) next.put(id, batch);
            });
        } catch (RuntimeException | Error failure) {
            for (var batch : replacements.values()) batch.close();
            throw failure;
        }
        positions = newPositions;
        batches = next;
        report.setCopiedRows(copied);
        for (var batch : sources.values()) batch.close();
    }

    void delete(String id) {
        invalidate(positions.remove(id));
    }

    private void invalidate(RowPointer p) {
        if (p != null) batches.get(p.batchId()).invalidate(p.rowIndex());
    }

    SelectResult select(SelectRow query, BatchScanner scanner) {
        var matches = Filters.compile(query);
        var order = ordering(query);
        var limit = query.getLimit();
        if (limit.getOffset() < 0 || limit.getCount() < 0)
            throw new IllegalArgumentException("Limit count and offset must be nonnegative");
        if (limit.hasCount() && limit.getCount() == 0) return SelectResult.getDefaultInstance();

        var rows = scanner.scan(batches.values(), matches);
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

    public void close() {
        for (ArrowBatch batch : batches.values()) batch.close();
        memory.close();
    }
}
