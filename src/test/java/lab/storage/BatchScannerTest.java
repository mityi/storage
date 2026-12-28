package lab.storage;

import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import lab.Limit;
import lab.Row;
import org.apache.arrow.memory.RootAllocator;
import org.junit.Test;

import static org.junit.Assert.*;

public class BatchScannerTest {
    @Test public void automaticScanSwitchesAtTwoBatches() {
        try (var memory = new RootAllocator(); var first = new ArrowBatch(memory);
             var second = new ArrowBatch(memory); var scanner = new BatchScanner()) {
            first.append(Row.newBuilder().setId("a").build());
            second.append(Row.newBuilder().setId("b").build());
            Thread caller = Thread.currentThread();
            assertTrue(scanner.scan(List.of(), (batch, i) -> true).isEmpty());
            assertEquals(1, scanner.scan(List.of(first),
                    (batch, i) -> Thread.currentThread() == caller).size());
            assertEquals(2, scanner.scan(List.of(first, second),
                    (batch, i) -> Thread.currentThread().isVirtual()).size());
        }
    }

    @Test public void allModesAgreeAfterUpdatesAndDeletes() {
        try (var table = new ArrowTable(); var reference = ExecutionMode.SEQUENTIAL.scanner()) {
            ScanBenchmark.populate(table, 3 * ArrowBatch.CAPACITY);
            table.delete("book-1");
            table.put(Row.newBuilder().setId("book-0").setPrice(101).build());
            var queries = ScanBenchmark.queries();
            queries.put("page", queries.get("top10").toBuilder()
                    .setLimit(Limit.newBuilder().setOffset(1020).setCount(20)).build());
            for (var mode : ExecutionMode.values()) {
                try (var scanner = mode.scanner()) {
                    for (var query : queries.values())
                        assertEquals(mode.name(), table.select(query, reference), table.select(query, scanner));
                }
            }
        }
    }

    @Test public void failedWorkerDoesNotLeaveOtherBatchesRunning() {
        try (var memory = new RootAllocator();
             var first = new ArrowBatch(memory); var second = new ArrowBatch(memory)) {
            first.append(Row.newBuilder().setId("a").build());
            second.append(Row.newBuilder().setId("b").build());
            for (var mode : List.of(ExecutionMode.VIRTUAL_THREADS, ExecutionMode.FIXED_THREAD_POOL)) {
                try (var scanner = mode.scanner()) {
                    var finished = new AtomicBoolean();
                    assertThrows(CompletionException.class, () -> scanner.scan(List.of(first, second), (batch, i) -> {
                        if (batch == first) throw new IllegalStateException("test failure");
                        finished.set(true);
                        return false;
                    }));
                    assertTrue(finished.get());
                    assertEquals(2, scanner.scan(List.of(first, second), (batch, i) -> true).size());
                }
            }
        }
    }
}
