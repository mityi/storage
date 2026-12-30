package lab.storage;

import java.util.List;
import lab.*;
import org.apache.arrow.memory.RootAllocator;
import org.junit.Test;

import static lab.Books.*;
import static lab.Condition.Type.*;
import static org.junit.Assert.*;

public class QueryPlanTest {
    private static Condition where(String field, Condition.Type op, Value... values) {
        return Condition.newBuilder().setField(field).setType(op).addAllValues(List.of(values)).build();
    }

    private static Filters.Plan plan(Condition condition) {
        return Filters.compile(SCHEMA, query().addWhere(condition).build());
    }

    @Test public void pruningSkipsImpossibleBatchesButKeepsBoundaries() {
        try (var memory = new RootAllocator();
             var batch = new ArrowBatch(memory, ArrowSchemaFactory.create(SCHEMA))) {
            batch.append(book("a").putFields("count", number(10)).build());
            batch.append(book("b").putFields("count", number(20)).build());
            assertFalse(plan(where("count", GT, number(20))).mayMatch().test(batch));
            assertTrue(plan(where("count", GTE, number(20))).mayMatch().test(batch));
            assertFalse(plan(where("count", LT, number(10))).mayMatch().test(batch));
            assertTrue(plan(where("count", LTE, number(10))).mayMatch().test(batch));
            assertFalse(plan(where("id", EQ, text("c"), text("d"))).mayMatch().test(batch));
            assertTrue(plan(where("id", EQ, text("a"), text("d"))).mayMatch().test(batch));
            assertFalse(plan(where("active", EQ, flag(false)).toBuilder().setNe(true).build()).mayMatch().test(batch));
            batch.invalidate(1);
            assertTrue(plan(where("count", EQ, number(10))).mayMatch().test(batch));
            batch.append(book("new").putFields("count", number(50)).build());
            assertTrue(plan(where("count", GT, number(20))).mayMatch().test(batch));
        }
    }

    @Test public void pruningNeverDropsAnActualMatch() {
        try (var memory = new RootAllocator();
             var batch = new ArrowBatch(memory, ArrowSchemaFactory.create(SCHEMA))) {
            for (double value : new double[]{-0.0, 0, 4, Double.NaN})
                batch.append(book("v" + value).putFields("price", price(value)).build());
            for (var op : List.of(EQ, LT, LTE, GT, GTE)) {
                for (boolean negate : List.of(false, true)) {
                    for (double bound : new double[]{-1, -0.0, 0, 4, 5, Double.NaN}) {
                        var filter = plan(where("price", op, price(bound)).toBuilder().setNe(negate).build());
                        for (int i = 0; i < batch.liveCount(); i++)
                            if (filter.matches().test(batch, i)) assertTrue(filter.mayMatch().test(batch));
                    }
                }
            }
        }
    }

    @Test public void everyPageMatchesFullSortAfterMutationsAndCompaction() {
        try (var table = new ArrowTable(SCHEMA); var scanner = new BatchScanner()) {
            for (int i = 0; i < 2200; i++)
                table.put(book((i % 2 == 0 ? "猫" : "😀") + i).putFields("price", price(i % 11))
                        .putFields("count", number(i % 7)).putFields("active", flag(i % 3 == 0))
                        .putFields("name", text("title" + i % 4)).build());
            for (int i = 0; i < 600; i++) table.delete((i % 2 == 0 ? "猫" : "😀") + i);
            table.put(book("猫1000").putFields("price", price(99)).build());
            for (int pass = 0; pass < 2; pass++) {
                for (String field : List.of("price", "name", "count", "active", "id")) {
                    var q = query().addWhere(where("price", GT, price(1)))
                            .addOrder(Order.newBuilder().setField(field).setDirection(Order.Direction.DESC))
                            .addOrder(Order.newBuilder().setField("count"));
                    var all = table.select(q.build(), scanner).getRowsList();
                    for (var limit : List.of(Limit.newBuilder().setCount(10),
                            Limit.newBuilder().setOffset(47).setCount(13),
                            Limit.newBuilder().setOffset(1000),
                            Limit.newBuilder().setOffset(Integer.MAX_VALUE).setCount(Integer.MAX_VALUE))) {
                        var page = table.select(q.clone().setLimit(limit).build(), scanner);
                        var expected = all.stream().skip(limit.getOffset())
                                .limit(limit.hasCount() ? limit.getCount() : Long.MAX_VALUE).toList();
                        assertEquals(field, expected, page.getRowsList());
                    }
                }
                table.compact(CompactionConfig.newBuilder().setMaxBatches(4).setMinObsoleteRatio(.5).build(),
                        CompactionResult.newBuilder());
            }
        }
    }
}
