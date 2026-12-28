package lab.application;

import java.io.IOException;
import lab.*;

// Store serializes all access, including catalog changes and maintenance.
public interface TableRepository extends AutoCloseable {
    final class DuplicateTable extends IllegalArgumentException {
        public DuplicateTable(String name) { super("Table already exists: " + name); }
    }

    TableSchema create(CreateTableRequest request) throws IOException;
    void drop(String table) throws IOException;
    TableList list();
    TableSchema schema(String table);
    Row find(String table, String id);
    SelectResult select(SelectRequest query);
    void save(String table, Row row) throws IOException;
    void remove(String table, String id) throws IOException;
    TableStats stats(String table);
    void maintain(String table, CompactionConfig config, CompactionResult.Builder report);
    @Override void close();
}
