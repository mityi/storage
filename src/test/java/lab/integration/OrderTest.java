package lab.integration;

import lab.Limit;
import lab.Order;
import lab.Row;
import lab.SelectRow;
import lab.SelectWhere;
import lab.Value;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.*;

public class OrderTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    @Test public void filterThenOrderThenPage() throws Exception {
        try (Store store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            Row a = Row.newBuilder().setId("a").setName("Z").setActive(true).setPrice(5).build();
            Row b = a.toBuilder().setId("b").build();
            Row c = a.toBuilder().setId("c").setName("A").build();
            Row d = a.toBuilder().setId("d").setPrice(10).build();
            for (Row row : java.util.List.of(b, a, c, d)) store.put(row);
            store.put(d.toBuilder().setId("e").setActive(false).setPrice(20).build());
            var query = SelectRow.newBuilder()
                    .setActive(SelectWhere.newBuilder().addValues(Value.newBuilder().setFlag(true)))
                    .addOrder(Order.newBuilder().setField(Order.Field.PRICE).setDirection(Order.Direction.DESC))
                    .addOrder(Order.newBuilder().setField(Order.Field.NAME));
            assertEquals(java.util.List.of(d,c,a,b), store.select(query.build()).getRowsList());
            var limit = Limit.newBuilder().setOffset(1);
            assertEquals(java.util.List.of(c,a,b), store.select(query.setLimit(limit).build()).getRowsList());
            limit.setCount(2);
            assertEquals(java.util.List.of(c,a), store.select(query.setLimit(limit).build()).getRowsList());
            limit.setCount(Integer.MAX_VALUE);
            assertEquals(3, store.select(query.setLimit(limit).build()).getRowsCount());
            assertEquals(0, store.select(query.setLimit(limit.setOffset(9)).build()).getRowsCount());
            assertEquals(0, store.select(query.setLimit(limit.clear().setCount(0)).build()).getRowsCount());
        }
    }

    @Test public void invalidOptionsFailEvenOnEmptyTable() throws Exception {
        try (Store store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            var query = SelectRow.newBuilder();
            assertThrows(IllegalArgumentException.class, () ->
                    store.select(query.setLimit(Limit.newBuilder().setOffset(-1)).build()));
            assertThrows(IllegalArgumentException.class, () ->
                    store.select(query.setLimit(Limit.newBuilder().setCount(-1)).build()));
            assertThrows(IllegalArgumentException.class, () ->
                    store.select(query.clear().addOrder(Order.newBuilder().setFieldValue(99)).build()));
            assertThrows(IllegalArgumentException.class, () ->
                    store.select(query.clear().addOrder(Order.newBuilder().setDirectionValue(99)).build()));
        }
    }
}
