package lab.storage;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiPredicate;
import lab.Row;

// The caller holds the Store lock until every worker has stopped reading Arrow.
final class BatchScanner implements AutoCloseable {
    private final ExecutorService executor;

    private final int parallelFrom;

    BatchScanner() {
        this(Executors.newVirtualThreadPerTaskExecutor(), 2);
    }

    // The benchmark can force a strategy independently of table size.
    BatchScanner(ExecutorService executor, int parallelFrom) {
        this.executor = executor;
        this.parallelFrom = parallelFrom;
    }

    ArrayList<Row> scan(Collection<ArrowBatch> batches, BiPredicate<ArrowBatch, Integer> matches) {
        var rows = new ArrayList<Row>();
        if (executor == null || batches.size() < parallelFrom) {
            for (var batch : batches) collect(batch, matches, rows);
            return rows;
        }

        // One private result list per batch. Only the caller merges the lists.
        var tasks = new ArrayList<CompletableFuture<List<Row>>>(batches.size());
        try {
            for (var batch : batches) {
                tasks.add(CompletableFuture.supplyAsync(() -> {
                    var local = new ArrayList<Row>();
                    collect(batch, matches, local);
                    return local;
                }, executor));
            }
        } finally {
            // Wait even on submission or worker failure. Otherwise a writer could
            // mutate or close an Arrow vector while another worker still uses it.
            CompletableFuture.allOf(tasks.toArray(CompletableFuture[]::new)).join();
        }
        for (var task : tasks) rows.addAll(task.join());
        return rows;
    }

    private static void collect(ArrowBatch batch, BiPredicate<ArrowBatch, Integer> matches,
                                List<Row> rows) {
        for (int i = batch.nextLive(0); i >= 0; i = batch.nextLive(i + 1)) {
            if (matches.test(batch, i)) rows.add(batch.read(i));
        }
    }

    public void close() {
        if (executor != null) executor.close();
    }
}
