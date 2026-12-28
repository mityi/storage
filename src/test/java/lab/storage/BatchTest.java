package lab.storage;

import lab.*;
import static lab.Books.*;

import java.util.List;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.apache.arrow.memory.RootAllocator;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.*;

public class BatchTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    @Test public void invalidationDoesNotReusePhysicalSlots() {
        try (var memory = new RootAllocator(); var batch = new ArrowBatch(memory, ArrowSchemaFactory.create(SCHEMA))) {
            for (int i = 0; i < ArrowBatch.CAPACITY; i++) {
                assertEquals(i, batch.append(book("item-" + i).build()));
                batch.invalidate(i);
            }
            assertTrue(batch.isFull());
            assertEquals(-1, batch.nextLive(0));
            assertThrows(IllegalStateException.class, () -> batch.append(Row.getDefaultInstance()));
        }
    }

    @Test public void updatesAndDeletesAcrossThreeBatches() throws Exception {
        String path = temp.newFolder().toString();
        int n = ArrowBatch.CAPACITY;
        try (Store store = new Store(new RocksArrowRepository(path))) {
            store.create(CREATE);
            for (int i = 0; i < 2 * n; i++)
                store.put("books", book("id-" + i).putFields("count", number(i)).build());

            // Replace the last row of batch zero and remove the first row of batch one.
            store.update(patch("id-" + (n - 1)).putFields("count", number(-1)).build());
            store.delete("books", "id-" + n);
            store.delete("books", "id-0");
            store.put("books", book("id-0").putFields("count", number(3 * n)).build());
            checkRows(store, n);
        }
        try (Store store = new Store(new RocksArrowRepository(path))) {
            checkRows(store, n);
        }
    }

    private void checkRows(Store store, int n) {
        assertNull(store.get("books", "id-" + n));
        assertEquals(-1, store.get("books", "id-" + (n - 1)).getFieldsOrThrow("count").getInteger());
        assertEquals(2 * n - 1, store.select(query().build()).getRowsCount());
        var query = query()
                .addWhere(Condition.newBuilder().setField("count").setType(Condition.Type.GTE)
                        .addValues(Value.newBuilder().setInteger(n - 2)))
                .addOrder(Order.newBuilder().setField("count"))
                .setLimit(Limit.newBuilder().setCount(2));
        assertEquals(List.of(n - 2, n + 1), store.select(query.build()).getRowsList()
                .stream().map(r -> r.getFieldsOrThrow("count").getInteger()).toList());
        query.setLimit(Limit.newBuilder().setOffset(n - 1).setCount(2));
        assertEquals(List.of(2 * n - 1, 3 * n), store.select(query.build()).getRowsList()
                .stream().map(r -> r.getFieldsOrThrow("count").getInteger()).toList());
    }
}
