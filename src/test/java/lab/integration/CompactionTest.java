package lab.integration;

import io.grpc.ManagedChannelBuilder;
import lab.*;
import lab.application.CompactionSettings;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.*;

public class CompactionTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    private static void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > deadline) fail("Timed out waiting for background maintenance");
            Thread.sleep(10);
        }
    }

    @Test public void startupSettings() {
        var defaults = CompactionSettings.from(Map.of());
        assertEquals(30000, defaults.getIntervalMs());
        assertEquals(4, defaults.getMaxBatches());
        assertEquals(0.5, defaults.getMinObsoleteRatio(), 0);
        for (String invalid : new String[]{"0", "-1", "1.1", "NaN"})
            assertThrows(IllegalArgumentException.class, () ->
                    CompactionSettings.from(Map.of("MINIDB_COMPACT_RATIO", invalid)));
        assertThrows(IllegalArgumentException.class, () ->
                CompactionSettings.from(Map.of("MINIDB_COMPACT_INTERVAL_MS", "0")));
        assertThrows(IllegalArgumentException.class, () ->
                CompactionSettings.from(Map.of("MINIDB_COMPACT_MAX_BATCHES", "-1")));
    }

    @Test public void backgroundMergePreservesRowsAndReportsThroughGrpc() throws Exception {
        var config = CompactionSettings.from(Map.of("MINIDB_COMPACT_INTERVAL_MS", "25"));
        String path = temp.newFolder().toString();
        var all = SelectRow.getDefaultInstance();
        SelectResult expected;
        try (var store = new Store(new RocksArrowRepository(path), config)) {
            var server = Main.start(store, 0);
            var channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
            try {
                var client = TableGrpc.newBlockingStub(channel);
                var request = MetaRequest.getDefaultInstance();
                assertFalse(client.meta(request).hasLastCompaction());
                // Hold the normal store lock only while constructing the fixture.
                synchronized (store) {
                    for (int i = 0; i < 10000; i++)
                        store.put(Row.newBuilder().setId("item-" + i).setCount(i).build());
                    for (int i = 0; i < 512; i++) {
                        store.delete("item-" + i);
                        store.delete("item-" + (2048 + i));
                    }
                    expected = store.select(all);
                    assertFalse(store.meta().hasLastCompaction());
                }
                await(() -> store.meta().hasLastCompaction());
                var meta = client.meta(request);
                var result = meta.getLastCompaction();
                assertEquals(config, meta.getConfig());
                assertTrue(result.getSuccess());
                assertTrue(result.getDurationMs() > 0);
                assertEquals(2, result.getSourceBatches());
                assertEquals(1024, result.getCopiedRows());
                assertEquals(10, result.getBefore().getBatchCount());
                assertEquals(9, result.getAfter().getBatchCount());
                assertEquals(0, result.getAfter().getObsoleteRows());
                assertEquals(8976, result.getAfter().getLiveRows());
                assertTrue(result.getBefore().getAllocatedBytes() > result.getAfter().getAllocatedBytes());
                assertEquals(meta.getCurrent(), result.getAfter());
                assertEquals(expected, store.select(all));
                for (Row row : expected.getRowsList()) assertEquals(row, store.get(row.getId()));
                await(() -> store.meta().getLastCheckEpochMs() > meta.getLastCheckEpochMs());
                assertEquals(result, client.meta(request).getLastCompaction());
                store.update(UpdateRow.newBuilder().setId("item-512").setName("moved").build());
                store.delete("item-2560");
                expected = store.select(all);
            } finally {
                channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        }
        try (var reopened = new Store(new RocksArrowRepository(path))) {
            assertEquals(expected, reopened.select(all));
            assertFalse(reopened.meta().hasLastCompaction());
        }
    }

    @Test public void keepHealthyBatchAndPartlyFilledWriter() throws Exception {
        var config = CompactionSettings.from(Map.of("MINIDB_COMPACT_INTERVAL_MS", "20"));
        try (var store = new Store(new RocksArrowRepository(temp.newFolder().toString()), config)) {
            long previous;
            synchronized (store) {
                for (int i = 0; i < 1024; i++) store.put(Row.newBuilder().setId("item-" + i).build());
                for (int i = 0; i < 511; i++) store.delete("item-" + i);
                for (int i = 0; i < 10; i++) store.put(Row.newBuilder().setId("tail").setCount(i).build());
                previous = store.meta().getLastCheckEpochMs();
            }
            await(() -> store.meta().getLastCheckEpochMs() > previous);
            assertFalse(store.meta().hasLastCompaction());
            assertEquals(520, store.meta().getCurrent().getObsoleteRows());
            assertEquals(9, store.get("tail").getCount());
        }
    }

    @Test public void emptyBatchesDisappearInBoundedPasses() throws Exception {
        var config = CompactionSettings.from(Map.of("MINIDB_COMPACT_INTERVAL_MS", "15",
                "MINIDB_COMPACT_MAX_BATCHES", "1", "MINIDB_COMPACT_RATIO", "1"));
        try (var store = new Store(new RocksArrowRepository(temp.newFolder().toString()), config)) {
            synchronized (store) {
                for (int i = 0; i < 2049; i++) store.put(Row.newBuilder().setId("x").setCount(i).build());
                store.delete("x");
            }
            await(() -> store.meta().getCurrent().getBatchCount() == 0);
            var last = store.meta().getLastCompaction();
            assertEquals(1, last.getBefore().getBatchCount());
            assertEquals(1, last.getSourceBatches());
            assertEquals(0, last.getCopiedRows());
            assertEquals(0, last.getAfter().getAllocatedBytes());
            assertNull(store.get("x"));
            store.put(Row.newBuilder().setId("x").build());
            assertNotNull(store.get("x"));
        }
    }
}
