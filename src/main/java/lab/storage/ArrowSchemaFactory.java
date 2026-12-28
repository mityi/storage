package lab.storage;

import lab.TableSchema;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.*;

final class ArrowSchemaFactory {
    static Schema create(TableSchema schema) {
        return new Schema(schema.getFieldsList().stream().map(field -> {
            ArrowType type = switch (field.getType()) {
                case STRING -> new ArrowType.Utf8();
                case INT -> new ArrowType.Int(32, true);
                case DOUBLE -> new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
                case BOOLEAN -> new ArrowType.Bool();
                default -> throw new IllegalArgumentException("Unknown type");
            };
            return Field.notNullable(field.getName(), type);
        }).toList());
    }
}
