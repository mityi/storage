package lab.application;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lab.*;
import java.util.HashMap;
import lab.domain.RowRules;

// Keep the lock across the entire read-modify-write, including partial updates.
public final class Store implements AutoCloseable {
    private final TableRepository rows;

    private final CompactionConfig config;
    private final ScheduledExecutorService worker;
    private final Map<String,CompactionResult> last = new HashMap<>();
    private final Map<String,Long> checks = new HashMap<>();
    private int nextTable;

    public Store(TableRepository rows) {
        this(rows, CompactionSettings.from(Map.of()));
    }

    public Store(TableRepository rows, CompactionConfig config) {
        CompactionSettings.validate(config);
        this.rows = rows;
        this.config = config;
        worker = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("minidb-compaction").factory());
        long delay = config.getIntervalMs();
        worker.scheduleWithFixedDelay(this::checkBatches, delay, delay, TimeUnit.MILLISECONDS);
    }

    public synchronized TableSchema create(CreateTableRequest request) throws IOException {
        return rows.create(request);
    }

    public synchronized TableList list() { return rows.list(); }
    public synchronized TableSchema describe(String name) { return rows.schema(name); }

    public synchronized void drop(String name) throws IOException {
        rows.drop(name);
        last.remove(name);
        checks.remove(name);
    }

    public synchronized TableMeta meta(String name) {
        var meta = TableMeta.newBuilder().setConfig(config).setCurrent(rows.stats(name))
                .setLastCheckEpochMs(checks.getOrDefault(name, 0L));
        if (last.containsKey(name)) meta.setLastCompaction(last.get(name));
        return meta.build();
    }

    // One shared work budget. Rotate the first table so busy tables cannot starve others.
    private synchronized void checkBatches() {
        if (worker.isShutdown()) return;
        try {
            var tables = rows.list().getTablesList();
            int remaining = config.getMaxBatches();
            for (int i = 0; i < tables.size() && remaining > 0; i++) {
                nextTable %= tables.size();
                String name = tables.get(nextTable++).getTable();
                remaining -= checkTable(name, remaining);
            }
        } catch (RuntimeException error) {
            error.printStackTrace();
        }
    }

    private int checkTable(String name, int remaining) {
        long now = System.currentTimeMillis();
        checks.put(name, now);
        long start = System.nanoTime();
        var report = CompactionResult.newBuilder().setStartedEpochMs(now).setBefore(rows.stats(name));
        try {
            rows.maintain(name, config.toBuilder().setMaxBatches(remaining).build(), report);
            if (report.getSourceBatches() == 0) return 0;
            report.setSuccess(true);
        } catch (RuntimeException error) {
            report.setError(error.getClass().getSimpleName());
            error.printStackTrace();
        }
        last.put(name, report.setAfter(rows.stats(name)).setDurationMs((System.nanoTime() - start) / 1e6).build());
        return report.getSourceBatches();
    }

    public synchronized void put(String table, Row row) throws IOException {
        RowRules.validate(rows.schema(table), row);
        rows.save(table, row);
    }

    public synchronized Row get(String table, String id) {
        RowRules.validateId(id);
        return rows.find(table, id);
    }

    public synchronized Row update(UpdateRequest patch) throws IOException {
        String table = patch.getTable();
        if (patch.getFieldsCount() == 0) throw new IllegalArgumentException("Empty update");
        RowRules.fields(rows.schema(table), patch.getFieldsMap());
        Row current = get(table, patch.getId());
        if (current == null) return null;
        Row updated = current.toBuilder().putAllFields(patch.getFieldsMap()).build();
        rows.save(table, updated);
        return updated;
    }

    public synchronized Row delete(String table, String id) throws IOException {
        Row current = get(table, id);
        if (current != null) rows.remove(table, id);
        return current;
    }

    public synchronized SelectResult select(SelectRequest query) {
        return rows.select(query);
    }

    public synchronized void close() {
        // Never await a worker that might be waiting for this monitor.
        worker.shutdownNow();
        rows.close();
    }
}
