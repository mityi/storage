package lab.application;

import java.io.IOException;
import lab.CompactionConfig;
import lab.CompactionResult;
import lab.Row;
import lab.SelectResult;
import lab.SelectRow;
import lab.TableStats;

// One Store owns the repository and serializes access to it.
public interface TableRepository extends AutoCloseable {
    Row find(String id);
    SelectResult select(SelectRow query);
    void save(Row row) throws IOException;
    void remove(String id) throws IOException;
    TableStats stats();
    void maintain(CompactionConfig config, CompactionResult.Builder report);
    @Override void close();
}
