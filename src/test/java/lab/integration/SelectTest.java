package lab.integration;

import java.util.List;
import lab.*;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.junit.*;
import org.junit.rules.TemporaryFolder;
import static lab.Books.*;
import static lab.Condition.Type.*;
import static org.junit.Assert.*;

public class SelectTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    private Condition condition(String field, Condition.Type op, Value... values) {
        return Condition.newBuilder().setField(field).setType(op).addAllValues(List.of(values)).build();
    }

    @Test public void customSchemaRangesNegationAndId() throws Exception {
        try (var store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            store.create(CreateTableRequest.newBuilder().setTable("cities")
                    .addFields(field("population", DataType.INT)).addFields(field("region", DataType.STRING)).build());
            for (int i = 1; i <= 4; i++) store.put("cities", Row.newBuilder().setId("c" + i)
                    .putFields("region", text("r" + i)).putFields("population", number(i)).build());
            var query = SelectRequest.newBuilder().setTable("cities")
                    .addWhere(condition("population", GTE, number(2))).addWhere(condition("population", LT, number(4)))
                    .addOrder(Order.newBuilder().setField("population").setDirection(Order.Direction.DESC));
            assertEquals(List.of("c3", "c2"), store.select(query.build()).getRowsList().stream().map(Row::getId).toList());
            query.addWhere(condition("region", EQ, text("r3"), text("r4")).toBuilder().setNe(true));
            query.addWhere(condition("id", EQ, text("c2")));
            assertEquals("c2", store.select(query.build()).getRows(0).getId());
        }
    }

    @Test public void rejectInvalidConditionsOnEmptyTable() throws Exception {
        try (var store = new Store(new RocksArrowRepository(temp.newFolder().toString()))) {
            store.create(CREATE);
            for (var c : List.of(condition("bad", EQ, text("x")), condition("active", GT, flag(true)),
                    condition("price", GT, number(3)), condition("name", EQ), condition("count", LT, number(1), number(2))))
                assertThrows(IllegalArgumentException.class, () -> store.select(query().addWhere(c).build()));
        }
    }
}
