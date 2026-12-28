package lab.integration;

import io.grpc.*;
import lab.Key;
import lab.Main;
import lab.Row;
import lab.SelectRow;
import lab.TableGrpc;
import lab.UpdateRow;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.*;

public class MutationTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    @Test public void partialUpdateAndDeleteSurviveRestart() throws Exception {
        String path = temp.newFolder().toString();
        Row book = Row.newBuilder().setId("book").setName("Java").setCount(3)
                .setActive(true).setPrice(5).build();
        var patch = UpdateRow.newBuilder().setId("book").setCount(0).setActive(false).build();
        Row expected = book.toBuilder().setCount(0).setActive(false).build();
        var all = SelectRow.getDefaultInstance();
        try (Store store = new Store(new RocksArrowRepository(path))) {
            store.put(book);
            assertEquals(expected, store.update(patch));
            assertEquals(java.util.List.of(expected), store.select(all).getRowsList());
        }
        try (Store store = new Store(new RocksArrowRepository(path))) {
            assertEquals(expected, store.get("book"));
            assertEquals(expected, store.delete("book"));
            assertNull(store.get("book"));
            assertEquals(0, store.select(all).getRowsCount());
        }
        try (Store store = new Store(new RocksArrowRepository(path))) {
            assertNull(store.get("book"));
            store.put(book);
            assertEquals(java.util.List.of(book), store.select(all).getRowsList());
        }
    }

    @Test public void grpcMutationsAndErrors() throws Exception {
        try (Store store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            Server server = Main.start(store, 0);
            var channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
            try {
                var client = TableGrpc.newBlockingStub(channel);
                var key = Key.newBuilder().setId("a").build();
                var patch = UpdateRow.newBuilder().setId("a").setName("").setPrice(0).build();
                assertEquals(Status.Code.NOT_FOUND, assertThrows(StatusRuntimeException.class,
                        () -> client.update(patch)).getStatus().getCode());
                var row = Row.newBuilder().setId("a").setCount(1).build();
                client.put(row.toBuilder().setName("old").setPrice(4).build());
                assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                        () -> client.update(UpdateRow.newBuilder().setId("a").build())).getStatus().getCode());
                assertEquals(row, client.update(patch));
                assertEquals(row, client.delete(key));
                assertEquals(Status.Code.NOT_FOUND, assertThrows(StatusRuntimeException.class,
                        () -> client.delete(key)).getStatus().getCode());
                assertEquals(Status.Code.INVALID_ARGUMENT, assertThrows(StatusRuntimeException.class,
                        () -> client.delete(Key.getDefaultInstance())).getStatus().getCode());
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
            }
        }
    }
}
