package lab;

import lab.domain.RowRules;

// Example schema shared only by tests and benchmarks.
public final class Books {
    public static FieldDefinition field(String name, DataType type) {
        return FieldDefinition.newBuilder().setName(name).setType(type).build();
    }
    public static final CreateTableRequest CREATE = CreateTableRequest.newBuilder().setTable("books")
            .addFields(field("name", DataType.STRING)).addFields(field("count", DataType.INT))
            .addFields(field("price", DataType.DOUBLE)).addFields(field("active", DataType.BOOLEAN)).build();
    public static final TableSchema SCHEMA = RowRules.define(CREATE, 1);

    public static Value text(String v) { return Value.newBuilder().setText(v).build(); }
    public static Value number(int v) { return Value.newBuilder().setInteger(v).build(); }
    public static Value price(double v) { return Value.newBuilder().setDecimal(v).build(); }
    public static Value flag(boolean v) { return Value.newBuilder().setFlag(v).build(); }
    public static Row.Builder book(String id) {
        return Row.newBuilder().setId(id).putFields("name", text("")).putFields("count", number(0))
                .putFields("price", price(0)).putFields("active", flag(false));
    }
    public static SelectRequest.Builder query() { return SelectRequest.newBuilder().setTable("books"); }
    public static UpdateRequest.Builder patch(String id) {
        return UpdateRequest.newBuilder().setTable("books").setId(id);
    }
}
