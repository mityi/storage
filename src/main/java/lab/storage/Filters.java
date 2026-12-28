package lab.storage;

import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Function;
import lab.SelectRow;
import lab.SelectWhere;
import lab.Value;

import static lab.SelectWhere.Type.*;
import static lab.Value.KindCase.*;

// Validate once before the scan, even if the table is empty.
final class Filters {
    static BiPredicate<ArrowBatch, Integer> compile(SelectRow query) {
        BiPredicate<ArrowBatch, Integer> matches = (batch, i) -> true;
        if (query.hasName())
            matches = matches.and(condition(query.getName(), TEXT, Value::getText, ArrowBatch::name));
        if (query.hasCount())
            matches = matches.and(condition(query.getCount(), INTEGER, Value::getInteger, ArrowBatch::count));
        if (query.hasPrice())
            matches = matches.and(condition(query.getPrice(), DECIMAL, Value::getDecimal, ArrowBatch::price));
        if (query.hasActive())
            matches = matches.and(condition(query.getActive(), FLAG, Value::getFlag, ArrowBatch::active));
        return matches;
    }

    private static <T extends Comparable<T>> BiPredicate<ArrowBatch, Integer> condition(
            SelectWhere filter, Value.KindCase kind,
            Function<Value, T> readValue, BiFunction<ArrowBatch, Integer, T> readColumn) {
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
        BiPredicate<ArrowBatch, Integer> match = switch (type) {
            case EQ -> (batch, i) -> values.contains(readColumn.apply(batch, i));
            case LT -> (batch, i) -> readColumn.apply(batch, i).compareTo(first) < 0;
            case LTE -> (batch, i) -> readColumn.apply(batch, i).compareTo(first) <= 0;
            case GT -> (batch, i) -> readColumn.apply(batch, i).compareTo(first) > 0;
            case GTE -> (batch, i) -> readColumn.apply(batch, i).compareTo(first) >= 0;
            default -> throw new IllegalArgumentException("Unknown comparison");
        };
        return filter.getNe() ? match.negate() : match;
    }
}
