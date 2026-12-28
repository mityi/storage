package lab.integration;

import io.grpc.*;
import lab.Key;
import lab.Main;
import lab.Row;
import lab.SelectRow;
import lab.SelectWhere;
import lab.TableGrpc;
import lab.Value;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.*;

public class StoreTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    @Test public void fullTableAndRestart() throws Exception {
        String path = temp.newFolder().toString();
        Row first = Row.newBuilder().setId("1").setName("猫").setCount(-1)
                .setPrice(42.25).setActive(true).build();
        Row second = first.toBuilder().setId("2").build();
        Row updated = first.toBuilder().setName("another name").setActive(false).build();
        try (Store store = new Store(new RocksArrowRepository(path))) {
            store.put(first);
            store.put(second);
            store.put(updated);
            assertEquals(updated, store.get("1"));
            assertEquals(second, store.get("2"));
            for (int i = 3; i < 1100; i++) store.put(first.toBuilder().setId("" + i).build());
            assertEquals(updated, store.get("1"));
            assertEquals(first.toBuilder().setId("1099").build(), store.get("1099"));
        }
        try (Store store = new Store(new RocksArrowRepository(path))) {
            // Select before any Get proves startup restored the full table.
            assertEquals(1099, store.select(SelectRow.getDefaultInstance()).getRowsCount());
            assertEquals(updated, store.get("1"));
            assertEquals(second, store.get("2"));
        }
    }

    @Test public void onlyLatestVersionMatchesBeforeAndAfterRestart() throws Exception {
        String path = temp.newFolder().toString();
        Row old = Row.newBuilder().setId("1").setPrice(30).build();
        Row latest = old.toBuilder().setPrice(70).setName("猫".repeat(4000)).build();
        var cheap = SelectRow.newBuilder().setPrice(SelectWhere.newBuilder()
                .setType(SelectWhere.Type.LT).addValues(Value.newBuilder().setDecimal(50))).build();
        for (int pass = 0; pass < 2; pass++) {
            try (Store store = new Store(new RocksArrowRepository(path))) {
                if (pass == 0) {
                    store.put(old);
                    store.put(latest);
                }
                assertEquals(0, store.select(cheap).getRowsCount());
                assertEquals(java.util.List.of(latest), store.select(SelectRow.getDefaultInstance()).getRowsList());
                assertEquals(latest, store.get("1"));
            }
        }
    }

    @Test public void grpcRoundTrip() throws Exception {
        try (Store store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            Server server = Main.start(store, 0);
            ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                    .usePlaintext().build();
            try {
                var client = TableGrpc.newBlockingStub(channel);
                var key = Key.newBuilder().setId("A").build();
                var row = Row.newBuilder().setId("A").setCount(5).build();
                assertEquals(Status.Code.NOT_FOUND, assertThrows(StatusRuntimeException.class,
                        () -> client.get(key)).getStatus().getCode());
                assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                        () -> client.put(Row.getDefaultInstance())).getStatus().getCode());
                client.put(row);
                assertEquals(row, client.get(key));
                var update = row.toBuilder().setName("a".repeat(9000)).build();
                client.put(update);
                assertEquals(update, client.get(key));
                var all = SelectRow.getDefaultInstance();
                assertEquals(java.util.List.of(update), client.select(all).getRowsList());
                var invalid = SelectRow.newBuilder().setActive(SelectWhere.getDefaultInstance()).build();
                assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                        () -> client.select(invalid)).getStatus().getCode());
            } finally {
                channel.shutdownNow().awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination();
            }
        }
    }
}
