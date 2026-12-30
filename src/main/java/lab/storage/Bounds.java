package lab.storage;

import lab.Condition;
import lab.Value;

// Bounds cover all written slots. Deleting a slot can make them wider than
// necessary, but never hides a live row. Compaction rebuilds them on append.
final class Bounds {
    private Value low;
    private Value high;

    void include(Value value) {
        if (low == null || compare(value, low) < 0) low = value;
        if (high == null || compare(value, high) > 0) high = value;
    }

    private static int compare(Value a, Value b) {
        return switch (a.getKindCase()) {
            case TEXT -> a.getText().compareTo(b.getText());
            case INTEGER -> Integer.compare(a.getInteger(), b.getInteger());
            case DECIMAL -> Double.compare(a.getDecimal(), b.getDecimal());
            case FLAG -> Boolean.compare(a.getFlag(), b.getFlag());
            default -> throw new IllegalArgumentException("Missing value");
        };
    }

    boolean mayMatch(Condition filter) {
        if (low == null) return true;
        var values = filter.getValuesList();
        if (filter.getType() == Condition.Type.EQ) {
            // NOT IN can discard a constant column if its only value is excluded.
            if (filter.getNe()) return compare(low, high) != 0 || !values.contains(low);
            for (var value : values)
                if (compare(low, value) <= 0 && compare(high, value) >= 0) return true;
            return false;
        }
        int min = compare(low, values.getFirst());
        int max = compare(high, values.getFirst());
        return switch (filter.getType()) {
            case LT -> filter.getNe() ? max >= 0 : min < 0;
            case LTE -> filter.getNe() ? max > 0 : min <= 0;
            case GT -> filter.getNe() ? min <= 0 : max > 0;
            case GTE -> filter.getNe() ? min < 0 : max >= 0;
            default -> true;
        };
    }
}
