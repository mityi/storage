package lab.integration;

import lab.Limit;
import lab.Order;
import lab.Row;
import static lab.Books.*;
import lab.Condition;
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
            store.create(CREATE);
            Row a = book("a").putFields("name", text("Z")).putFields("active", flag(true)).putFields("price", price(5)).build();
            Row b = a.toBuilder().setId("b").build();
            Row c = a.toBuilder().setId("c").putFields("name", text("A")).build();
            Row d = a.toBuilder().setId("d").putFields("price", price(10)).build();
            for (Row row : java.util.List.of(b, a, c, d)) store.put("books", row);
            store.put("books", d.toBuilder().setId("e").putFields("active", flag(false)).putFields("price", price(20)).build());
            var query = query()
                    .addWhere(Condition.newBuilder().setField("active").addValues(Value.newBuilder().setFlag(true)))
                    .addOrder(Order.newBuilder().setField("price").setDirection(Order.Direction.DESC))
                    .addOrder(Order.newBuilder().setField("name"));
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
            store.create(CREATE);
            var query = query();
            assertThrows(IllegalArgumentException.class, () ->
                    store.select(query.setLimit(Limit.newBuilder().setOffset(-1)).build()));
            assertThrows(IllegalArgumentException.class, () ->
                    store.select(query.setLimit(Limit.newBuilder().setCount(-1)).build()));
            assertThrows(IllegalArgumentException.class, () ->
                    store.select(query().addOrder(Order.newBuilder().setField("missing")).build()));
            assertThrows(IllegalArgumentException.class, () ->
                    store.select(query().addOrder(Order.newBuilder().setField("id").setDirectionValue(99)).build()));
        }
    }
}
