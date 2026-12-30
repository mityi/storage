package lab.storage;

import java.util.*;
import java.util.function.*;
import lab.*;
import lab.domain.RowRules;
import org.apache.arrow.vector.*;

import static java.nio.charset.StandardCharsets.UTF_8;

final class Filters {
    // Resolve names and validate operands once, even for an empty table.
    record Plan(Predicate<ArrowBatch> mayMatch, BiPredicate<ArrowBatch, Integer> matches) {}

    static Plan compile(TableSchema schema, SelectRequest request) {
        var checks = new ArrayList<Predicate<ArrowBatch>>();
        var conditions = new ArrayList<BiPredicate<ArrowBatch, Integer>>();
        for (var condition : request.getWhereList()) {
            int c = RowRules.column(schema, condition.getField());
            var field = schema.getFields(c);
            var op = condition.getType();
            if (op == Condition.Type.UNRECOGNIZED ||
                    (field.getType() == DataType.BOOLEAN && op != Condition.Type.EQ))
                throw new IllegalArgumentException("Invalid comparison");
            if (condition.getValuesCount() == 0 || (op != Condition.Type.EQ && condition.getValuesCount() != 1))
                throw new IllegalArgumentException("EQ needs values, ranges need one value");
            for (var value : condition.getValuesList()) RowRules.checkType(field, value);
            checks.add(batch -> batch.mayMatch(c, condition));
            conditions.add(switch (field.getType()) {
                case STRING -> test(condition, Value::getText,
                        (b, i) -> new String(((VarCharVector)b.vectors().getVector(c)).get(i), UTF_8));
                case INT -> test(condition, Value::getInteger, (b, i) -> ((IntVector)b.vectors().getVector(c)).get(i));
                case DOUBLE -> test(condition, Value::getDecimal, (b, i) -> ((Float8Vector)b.vectors().getVector(c)).get(i));
                case BOOLEAN -> test(condition, Value::getFlag, (b, i) -> ((BitVector)b.vectors().getVector(c)).get(i) == 1);
                default -> throw new IllegalArgumentException("Unknown type");
            });
        }
        return new Plan(batch -> {
            for (var check : checks) if (!check.test(batch)) return false;
            return batch.liveCount() > 0;
        }, (batch, i) -> {
            for (var condition : conditions) if (!condition.test(batch, i)) return false;
            return true;
        });
    }

    private static <T extends Comparable<T>> BiPredicate<ArrowBatch, Integer> test(
            Condition condition, Function<Value,T> convert, BiFunction<ArrowBatch,Integer,T> read) {
        var values = condition.getValuesList().stream().map(convert).toList();
        return (batch, i) -> {
            T actual = read.apply(batch, i);
            int cmp = actual.compareTo(values.getFirst());
            boolean matches = switch (condition.getType()) {
                case EQ -> values.contains(actual);
                case LT -> cmp < 0;
                case LTE -> cmp <= 0;
                case GT -> cmp > 0;
                case GTE -> cmp >= 0;
                default -> throw new IllegalArgumentException("Unknown condition");
            };
            return matches != condition.getNe();
        };
    }

    static Comparator<Row> order(TableSchema schema, String field) {
        return switch (schema.getFields(RowRules.column(schema, field)).getType()) {
            case STRING -> Comparator.comparing(r -> r.getFieldsOrThrow(field).getText());
            case INT -> Comparator.comparingInt(r -> r.getFieldsOrThrow(field).getInteger());
            case DOUBLE -> Comparator.comparingDouble(r -> r.getFieldsOrThrow(field).getDecimal());
            case BOOLEAN -> Comparator.comparing(r -> r.getFieldsOrThrow(field).getFlag());
            default -> throw new IllegalArgumentException("Unknown type");
        };
    }
}
