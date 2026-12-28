package lab.integration;

import lab.Row;
import lab.SelectRow;
import lab.SelectWhere;
import lab.Value;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import static lab.SelectWhere.Type.*;
import static org.junit.Assert.*;

public class SelectTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    @Test public void combineFiltersAndNegateMembership() throws Exception {
        try (Store store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            Row a = Row.newBuilder().setId("a").setName("Java").setPrice(5).build();
            Row b = a.toBuilder().setId("b").setName("Kafka").setActive(true).build();
            Row c = a.toBuilder().setId("c").setName("Go").build();
            store.put(c);
            store.put(b);
            store.put(a);
            var names = SelectWhere.newBuilder()
                    .addValues(Value.newBuilder().setText("Java"))
                    .addValues(Value.newBuilder().setText("Kafka"));
            var query = SelectRow.newBuilder().setName(names);
            assertEquals(java.util.List.of(a, b), store.select(query.build()).getRowsList());
            query.setActive(SelectWhere.newBuilder().addValues(Value.newBuilder().setFlag(false)))
                 .setPrice(SelectWhere.newBuilder().setType(LTE).addValues(Value.newBuilder().setDecimal(5)));
            assertEquals(java.util.List.of(a), store.select(query.build()).getRowsList());
            query.setName(names.setNe(true));
            assertEquals(java.util.List.of(c), store.select(query.build()).getRowsList());
            var count = SelectWhere.newBuilder().addValues(Value.newBuilder().setInteger(0));
            for (var op : java.util.List.of(EQ, LT, LTE, GT, GTE)) {
                query.setCount(count.setType(op));
                assertEquals(op == LT || op == GT ? 0 : 1, store.select(query.build()).getRowsCount());
            }
        }
    }

    @Test public void rejectBadFiltersEvenOnEmptyTable() throws Exception {
        try (Store store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            var f = SelectWhere.newBuilder().setType(GT).addValues(Value.newBuilder().setFlag(false));
            assertThrows(IllegalArgumentException.class, () -> store.select(SelectRow.newBuilder().setActive(f).build()));
            assertThrows(IllegalArgumentException.class, () -> store.select(SelectRow.newBuilder().setCount(f).build()));
            var i = Value.newBuilder().setInteger(1);
            f.clearValues().addValues(i).addValues(i);
            assertThrows(IllegalArgumentException.class, () -> store.select(SelectRow.newBuilder().setCount(f).build()));
        }
    }
}
