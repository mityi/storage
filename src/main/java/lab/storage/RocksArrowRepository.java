package lab.storage;

import com.google.protobuf.InvalidProtocolBufferException;
import java.io.IOException;
import lab.CompactionConfig;
import lab.CompactionResult;
import lab.Row;
import lab.SelectResult;
import lab.SelectRow;
import lab.TableStats;
import lab.application.TableRepository;
import lab.domain.RowRules;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

import static java.nio.charset.StandardCharsets.UTF_8;

public final class RocksArrowRepository implements TableRepository {
    private final RocksDB disk;
    private final ArrowTable table;
    private final BatchScanner scanner;
    private boolean closed;
    private boolean ready;

    public RocksArrowRepository(String directory) throws RocksDBException, InvalidProtocolBufferException {
        scanner = new BatchScanner();
        RocksDB.loadLibrary();
        disk = RocksDB.open(directory);
        try {
            table = new ArrowTable();
        } catch (RuntimeException | Error failure) {
            disk.close();
            throw failure;
        }

        // Do not serve requests until every persisted row has been loaded.
        try {
            try (var cursor = disk.newIterator()) {
                for (cursor.seekToFirst(); cursor.isValid(); cursor.next()) {
                    Row row = Row.parseFrom(cursor.value());
                    RowRules.validateId(row.getId());
                    if (!java.util.Arrays.equals(cursor.key(), row.getIdBytes().toByteArray()))
                        throw new IllegalStateException("RocksDB key and row ID disagree");
                    table.put(row);
                }
                cursor.status();
            }
            ready = true;
        } finally {
            if (!ready) close();
        }
    }

    private void requireReady() {
        if (!ready) throw new IllegalStateException("Store unavailable. Reopen from RocksDB.");
    }

    public void save(Row row) throws IOException {
        requireReady();
        try {
            disk.put(row.getIdBytes().toByteArray(), row.toByteArray());
        } catch (RocksDBException error) {
            throw new IOException(error);
        }
        // If Arrow fails after persistence, block further requests until restart.
        ready = false;
        table.put(row);
        ready = true;
    }

    public void remove(String id) throws IOException {
        requireReady();
        try {
            disk.delete(id.getBytes(UTF_8));
        } catch (RocksDBException error) {
            throw new IOException(error);
        }
        ready = false;
        table.delete(id);
        ready = true;
    }

    public Row find(String id) {
        requireReady();
        return table.find(id);
    }

    public SelectResult select(SelectRow query) {
        requireReady();
        return table.select(query, scanner);
    }

    public TableStats stats() {
        return table.stats();
    }

    public void maintain(CompactionConfig config, CompactionResult.Builder report) {
        requireReady();
        table.compact(config, report);
    }

    public void close() {
        if (closed) return;
        closed = true;
        ready = false;
        try (disk; table; scanner) { /* Close workers before vectors and disk. */ }
    }
}
