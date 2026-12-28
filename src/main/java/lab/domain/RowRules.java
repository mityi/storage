package lab.domain;

import java.util.HashSet;
import java.util.Map;
import lab.*;

public final class RowRules {
    private RowRules() {}

    public static void name(String name) {
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]*"))
            throw new IllegalArgumentException("Invalid identifier: " + name);
    }

    public static TableSchema define(CreateTableRequest request, long id) {
        name(request.getTable());
        var schema = TableSchema.newBuilder().setTable(request.getTable()).setTableId(id)
                .addFields(FieldDefinition.newBuilder().setName("id").setType(DataType.STRING));
        var names = new HashSet<String>();
        for (var field : request.getFieldsList()) {
            String key = field.getName();
            name(key);
            if (key.equalsIgnoreCase("id") || !names.add(key))
                throw new IllegalArgumentException("Reserved or duplicate field: " + key);
            if (field.getType() == DataType.UNSPECIFIED || field.getType() == DataType.UNRECOGNIZED)
                throw new IllegalArgumentException("Unsupported type for " + key);
            schema.addFields(field);
        }
        return schema.build();
    }

    public static void validateId(String id) {
        if (id.isBlank()) throw new IllegalArgumentException("Provide a nonblank ID");
    }

    public static int column(TableSchema schema, String name) {
        for (int i = 0; i < schema.getFieldsCount(); i++)
            if (schema.getFields(i).getName().equals(name)) return i;
        throw new IllegalArgumentException("Unknown field: " + name);
    }

    public static void checkType(FieldDefinition field, Value value) {
        var expected = switch (field.getType()) {
            case STRING -> Value.KindCase.TEXT;
            case INT -> Value.KindCase.INTEGER;
            case DOUBLE -> Value.KindCase.DECIMAL;
            case BOOLEAN -> Value.KindCase.FLAG;
            default -> throw new IllegalArgumentException("Unknown type");
        };
        if (expected != value.getKindCase())
            throw new IllegalArgumentException("Expected " + expected + " for " + field.getName());
    }

    public static void validate(TableSchema schema, Row row) {
        validateId(row.getId());
        fields(schema, row.getFieldsMap());
        if (row.getFieldsCount() != schema.getFieldsCount() - 1)
            throw new IllegalArgumentException("Put requires all declared fields");
    }

    public static void fields(TableSchema schema, Map<String, Value> fields) {
        fields.forEach((name, value) -> {
            int index = column(schema, name);
            if (index == 0) throw new IllegalArgumentException("id is reserved");
            checkType(schema.getFields(index), value);
        });
    }
}
