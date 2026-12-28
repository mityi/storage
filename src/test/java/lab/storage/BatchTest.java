package lab.storage;

import java.util.List;
import lab.Limit;
import lab.Order;
import lab.Row;
import lab.SelectRow;
import lab.SelectWhere;
import lab.UpdateRow;
import lab.Value;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.apache.arrow.memory.RootAllocator;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.*;

public class BatchTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    @Test public void invalidationDoesNotReusePhysicalSlots() {
        try (var memory = new RootAllocator(); var batch = new ArrowBatch(memory)) {
            for (int i = 0; i < ArrowBatch.CAPACITY; i++) {
                assertEquals(i, batch.append(Row.newBuilder().setId("item-" + i).build()));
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
            for (int i = 0; i < 2 * n; i++)
                store.put(Row.newBuilder().setId("id-" + i).setCount(i).build());

            // Replace the last row of batch zero and remove the first row of batch one.
            store.update(UpdateRow.newBuilder().setId("id-" + (n - 1)).setCount(-1).build());
            store.delete("id-" + n);
            store.delete("id-0");
            store.put(Row.newBuilder().setId("id-0").setCount(3 * n).build());
            checkRows(store, n);
        }
        try (Store store = new Store(new RocksArrowRepository(path))) {
            checkRows(store, n);
        }
    }

    private void checkRows(Store store, int n) {
        assertNull(store.get("id-" + n));
        assertEquals(-1, store.get("id-" + (n - 1)).getCount());
        assertEquals(2 * n - 1, store.select(SelectRow.getDefaultInstance()).getRowsCount());
        var query = SelectRow.newBuilder()
                .setCount(SelectWhere.newBuilder().setType(SelectWhere.Type.GTE)
                        .addValues(Value.newBuilder().setInteger(n - 2)))
                .addOrder(Order.newBuilder().setField(Order.Field.COUNT))
                .setLimit(Limit.newBuilder().setCount(2));
        assertEquals(List.of(n - 2, n + 1), store.select(query.build()).getRowsList()
                .stream().map(Row::getCount).toList());
        query.setLimit(Limit.newBuilder().setOffset(n - 1).setCount(2));
        assertEquals(List.of(2 * n - 1, 3 * n), store.select(query.build()).getRowsList()
                .stream().map(Row::getCount).toList());
    }
}
