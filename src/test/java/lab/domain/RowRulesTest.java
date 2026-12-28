package lab.domain;

import lab.*;
import org.junit.Test;
import static lab.Books.*;
import static org.junit.Assert.*;

public class RowRulesTest {
    @Test public void automaticIdAndInvalidSchemas() {
        assertEquals(field("id", DataType.STRING), SCHEMA.getFields(0));
        for (var bad : new FieldDefinition[]{field("id", DataType.INT), field("ID", DataType.STRING),
                field("name", DataType.STRING), field("", DataType.STRING), field("x", DataType.UNSPECIFIED)})
            assertThrows(IllegalArgumentException.class, () -> RowRules.define(CREATE.toBuilder().addFields(bad).build(), 2));
    }

    @Test public void rejectMissingUnknownAndMistypedFields() {
        RowRules.validate(SCHEMA, book("a").build());
        for (var bad : new Row.Builder[]{book(" "), book("a").removeFields("count"),
                book("a").putFields("price", number(1)), book("a").putFields("extra", flag(false)),
                book("a").putFields("name", Value.getDefaultInstance()), book("a").putFields("id", text("b"))})
            assertThrows(IllegalArgumentException.class, () -> RowRules.validate(SCHEMA, bad.build()));
    }
}
