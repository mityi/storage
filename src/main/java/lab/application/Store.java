package lab.application;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lab.CompactionConfig;
import lab.CompactionResult;
import lab.Row;
import lab.SelectResult;
import lab.SelectRow;
import lab.TableMeta;
import lab.UpdateRow;
import lab.domain.RowRules;

// Keep the lock across the entire read-modify-write, including partial updates.
public final class Store implements AutoCloseable {
    private final TableRepository rows;

    private final CompactionConfig config;
    private final ScheduledExecutorService worker;
    private CompactionResult last;
    private long lastCheck;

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

    public synchronized TableMeta meta() {
        var meta = TableMeta.newBuilder().setConfig(config).setCurrent(rows.stats())
                .setLastCheckEpochMs(lastCheck);
        if (last != null) meta.setLastCompaction(last);
        return meta.build();
    }

    // Only the scheduler calls this. The same lock protects scans, writes and close.
    private synchronized void checkBatches() {
        if (worker.isShutdown()) return;
        lastCheck = System.currentTimeMillis();
        long start = System.nanoTime();
        var report = CompactionResult.newBuilder().setStartedEpochMs(lastCheck);
        try {
            report.setBefore(rows.stats());
            rows.maintain(config, report);
            if (report.getSourceBatches() == 0) return; // Preserve last real result.
            report.setSuccess(true);
        } catch (RuntimeException error) {
            // An uncaught exception would cancel all future checks.
            report.setError(error.getClass().getSimpleName());
            error.printStackTrace();
        }
        last = report.setAfter(rows.stats()).setDurationMs((System.nanoTime() - start) / 1e6).build();
    }

    public synchronized void put(Row row) throws IOException {
        RowRules.validateId(row.getId());
        rows.save(row);
    }

    public synchronized Row get(String id) {
        RowRules.validateId(id);
        return rows.find(id);
    }

    public synchronized Row update(UpdateRow patch) throws IOException {
        RowRules.validatePatch(patch);
        Row current = get(patch.getId());
        if (current == null) return null;
        Row updated = RowRules.apply(current, patch);
        rows.save(updated);
        return updated;
    }

    public synchronized Row delete(String id) throws IOException {
        Row current = get(id);
        if (current != null) rows.remove(id);
        return current;
    }

    public synchronized SelectResult select(SelectRow query) {
        return rows.select(query);
    }

    public synchronized void close() {
        // Never await a worker that might be waiting for this monitor.
        worker.shutdownNow();
        rows.close();
    }
}
