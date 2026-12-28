package lab.integration;

import io.grpc.*;
import lab.*;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.junit.*;
import org.junit.rules.TemporaryFolder;
import static lab.Books.*;
import static org.junit.Assert.*;

public class MutationTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    private void error(Status.Code code, Runnable call) {
        assertEquals(code, assertThrows(StatusRuntimeException.class, call::run).getStatus().getCode());
    }

    @Test public void grpcCatalogAndCrud() throws Exception {
        try (var store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            var server = Main.start(store, 0);
            var channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
            try {
                var catalog = CatalogGrpc.newBlockingStub(channel);
                var client = TableGrpc.newBlockingStub(channel);
                var table = TableRequest.newBuilder().setTable("books").build();
                var key = RowKey.newBuilder().setTable("books").setId("1").build();
                var row = book("1").putFields("count", number(3)).build();
                var put = PutRequest.newBuilder().setTable("books").setRow(row).build();
                error(Status.Code.NOT_FOUND, () -> client.put(put));
                assertEquals(SCHEMA, catalog.createTable(CREATE));
                error(Status.Code.ALREADY_EXISTS, () -> catalog.createTable(CREATE));
                assertEquals(SCHEMA, catalog.describeTable(table));
                assertEquals(SCHEMA, catalog.listTables(Empty.getDefaultInstance()).getTables(0));
                error(Status.Code.INVALID_ARGUMENT, () -> client.put(put.toBuilder()
                        .setRow(row.toBuilder().removeFields("name")).build()));
                assertEquals(row, client.put(put));
                assertEquals(row, client.get(key));
                error(Status.Code.INVALID_ARGUMENT, () -> client.update(patch("1").build()));
                error(Status.Code.INVALID_ARGUMENT, () -> client.update(patch("1").putFields("id", text("2")).build()));
                var update = patch("1").putFields("count", number(0)).build();
                assertEquals(book("1").build(), client.update(update));
                assertEquals(1, client.select(query().build()).getRowsCount());
                assertEquals(book("1").build(), client.delete(key));
                error(Status.Code.NOT_FOUND, () -> client.update(update));
                error(Status.Code.NOT_FOUND, () -> client.delete(key));
                catalog.dropTable(table);
                error(Status.Code.NOT_FOUND, () -> catalog.describeTable(table));
                assertEquals(0, catalog.listTables(Empty.getDefaultInstance()).getTablesCount());
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
            }
        }
    }
}
