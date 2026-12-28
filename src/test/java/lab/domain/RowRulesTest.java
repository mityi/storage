package lab.domain;

import lab.Row;
import lab.UpdateRow;
import org.junit.Test;

import static org.junit.Assert.*;

public class RowRulesTest {
    @Test public void omittedFieldsSurviveExplicitDefaults() {
        Row original = Row.newBuilder().setId("1").setName("Book").setActive(true).build();
        UpdateRow patch = UpdateRow.newBuilder().setId("1").setActive(false).build();
        RowRules.validatePatch(patch);
        assertEquals(original.toBuilder().setActive(false).build(), RowRules.apply(original, patch));
    }

    @Test public void rejectBlankKeysAndEmptyPatches() {
        assertThrows(IllegalArgumentException.class, () -> RowRules.validateId(" "));
        assertThrows(IllegalArgumentException.class, () ->
                RowRules.validatePatch(UpdateRow.newBuilder().setId("1").build()));
    }
}
