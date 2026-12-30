package lab.storage;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.BitSet;
import java.util.function.Function;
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

    record Hits(ArrowBatch batch, BitSet rows) {}

    List<Hits> positions(Collection<ArrowBatch> batches, BiPredicate<ArrowBatch, Integer> matches) {
        return map(batches, batch -> {
            var bits = new BitSet();
            for (int i = batch.nextLive(0); i >= 0; i = batch.nextLive(i + 1))
                if (matches.test(batch, i)) bits.set(i);
            return new Hits(batch, bits);
        });
    }

    ArrayList<Row> scan(Collection<ArrowBatch> batches, BiPredicate<ArrowBatch, Integer> matches) {
        var rows = new ArrayList<Row>();
        for (var group : map(batches, batch -> {
            var local = new ArrayList<Row>();
            for (int i = batch.nextLive(0); i >= 0; i = batch.nextLive(i + 1))
                if (matches.test(batch, i)) local.add(batch.read(i));
            return local;
        })) rows.addAll(group);
        return rows;
    }

    private <T> List<T> map(Collection<ArrowBatch> batches, Function<ArrowBatch,T> work) {
        if (executor == null || batches.size() < parallelFrom)
            return batches.stream().map(work).toList();

        var tasks = new ArrayList<CompletableFuture<T>>(batches.size());
        try {
            for (var batch : batches)
                tasks.add(CompletableFuture.supplyAsync(() -> work.apply(batch), executor));
        } finally {
            // Wait even on submission or worker failure. Otherwise a writer could
            // mutate or close an Arrow vector while another worker still uses it.
            CompletableFuture.allOf(tasks.toArray(CompletableFuture[]::new)).join();
        }
        return tasks.stream().map(CompletableFuture::join).toList();
    }

    public void close() {
        if (executor != null) executor.close();
    }
}
