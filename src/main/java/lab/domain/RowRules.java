package lab.domain;

import lab.Row;
import lab.UpdateRow;

// Pure row rules shared by requests and startup validation.
public final class RowRules {
    private RowRules() {}

    public static void validateId(String id) {
        if (id.isBlank()) throw new IllegalArgumentException("Provide a nonblank ID");
    }

    public static void validatePatch(UpdateRow patch) {
        if (!patch.hasName() && !patch.hasCount() && !patch.hasPrice() && !patch.hasActive())
            throw new IllegalArgumentException("Provide at least one field to update");
    }

    public static Row apply(Row current, UpdateRow patch) {
        var builder = current.toBuilder();
        if (patch.hasName()) builder.setName(patch.getName());
        if (patch.hasCount()) builder.setCount(patch.getCount());
        if (patch.hasPrice()) builder.setPrice(patch.getPrice());
        if (patch.hasActive()) builder.setActive(patch.getActive());
        return builder.build();
    }
}
