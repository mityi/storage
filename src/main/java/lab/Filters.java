package lab;

import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;

import static lab.SelectWhere.Type.*;
import static lab.Value.KindCase.*;

// Validate once before the scan, even if the table is empty.
final class Filters {
    static IntPredicate compile(SelectRow query, ArrowTable table) {
        IntPredicate matches = i -> true;
        if (query.hasName())
            matches = matches.and(condition(query.getName(), TEXT, Value::getText, table::name));
        if (query.hasCount())
            matches = matches.and(condition(query.getCount(), INTEGER, Value::getInteger, table::count));
        if (query.hasPrice())
            matches = matches.and(condition(query.getPrice(), DECIMAL, Value::getDecimal, table::price));
        if (query.hasActive())
            matches = matches.and(condition(query.getActive(), FLAG, Value::getFlag, table::active));
        return matches;
    }

    private static <T extends Comparable<T>> IntPredicate condition(
            SelectWhere filter, Value.KindCase kind,
            Function<Value, T> readValue, IntFunction<T> readColumn) {
        var type = filter.getType();
        if (type == UNRECOGNIZED || (kind == FLAG && type != EQ))
            throw new IllegalArgumentException("Unsupported comparison for " + kind);
        if (filter.getValuesCount() == 0 || (type != EQ && filter.getValuesCount() != 1))
            throw new IllegalArgumentException("EQ needs at least one value, ranges need exactly one");
        for (Value value : filter.getValuesList()) {
            if (value.getKindCase() != kind)
                throw new IllegalArgumentException("Expected " + kind + ", got " + value.getKindCase());
        }

        var values = filter.getValuesList().stream().map(readValue).toList();
        T first = values.getFirst();
        IntPredicate match = switch (type) {
            case EQ -> i -> values.contains(readColumn.apply(i));
            case LT -> i -> readColumn.apply(i).compareTo(first) < 0;
            case LTE -> i -> readColumn.apply(i).compareTo(first) <= 0;
            case GT -> i -> readColumn.apply(i).compareTo(first) > 0;
            case GTE -> i -> readColumn.apply(i).compareTo(first) >= 0;
            default -> throw new IllegalArgumentException("Unknown comparison");
        };
        return filter.getNe() ? match.negate() : match;
    }
}
