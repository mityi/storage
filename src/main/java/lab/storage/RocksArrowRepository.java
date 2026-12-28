package lab.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.*;
import lab.*;
import lab.application.TableRepository;
import lab.domain.RowRules;
import org.rocksdb.*;

public final class RocksArrowRepository implements TableRepository {
    private record Table(TableSchema schema, ArrowTable data) {}
    private final Map<String,Table> tables = new TreeMap<>();
    private final BatchScanner scanner = new BatchScanner();
    private final RocksDB disk;
    private long nextId = 1;
    private boolean ready;

    public RocksArrowRepository(String directory) throws RocksDBException, IOException {
        RocksDB.loadLibrary();
        disk = RocksDB.open(directory);
        try {
            restore();
            ready = true;
        } finally {
            if (!ready) close();
        }
    }

    private void restore() throws RocksDBException, IOException {
        byte[] marker = disk.get(RocksKey.VERSION);
        try (var it = disk.newIterator()) {
            it.seekToFirst();
            if (marker == null) {
                it.status();
                if (it.isValid()) throw new IOException("Unversioned MiniDB data. Preserve it and use a fresh directory.");
                disk.put(RocksKey.VERSION, counter());
                return;
            }
            if (marker.length != 8) throw new IOException("Invalid catalog counter");
            nextId = ByteBuffer.wrap(marker).getLong();
            if (nextId <= 0) throw new IOException("Invalid next table ID");
            // Schema keys sort before data keys, so a single forward pass suffices.
            Map<Long,Table> ids = new HashMap<>();
            for (; it.isValid(); it.next()) {
                byte[] key = it.key();
                if (Arrays.equals(key, RocksKey.VERSION)) continue;
                if (key.length < 9) throw new IOException("Invalid database key");
                long id = ByteBuffer.wrap(key).getLong(1);
                if (key[0] == 1) {
                    var schema = TableSchema.parseFrom(it.value());
                    if (id <= 0 || id >= nextId || key.length != 9 || schema.getTableId() != id ||
                            tables.containsKey(schema.getTable()) || schema.getFieldsCount() == 0)
                        throw new IOException("Invalid table schema");
                    var input = CreateTableRequest.newBuilder().setTable(schema.getTable())
                            .addAllFields(schema.getFieldsList().subList(1, schema.getFieldsCount())).build();
                    if (!RowRules.define(input, id).equals(schema)) throw new IOException("Invalid schema");
                    var table = new Table(schema, new ArrowTable(schema));
                    tables.put(schema.getTable(), table);
                    ids.put(id, table);
                } else {
                    Table table = ids.get(id);
                    if (key[0] != 2 || table == null) throw new IOException("Unknown table key");
                    Row row = Row.parseFrom(it.value());
                    RowRules.validate(table.schema(), row);
                    if (!Arrays.equals(key, RocksKey.row(id, row.getId()))) throw new IOException("Row key mismatch");
                    table.data().put(row);
                }
            }
            it.status();
        }
    }

    private byte[] counter() { return ByteBuffer.allocate(8).putLong(nextId).array(); }
    private void check() {
        if (!ready) throw new IllegalStateException("Reopen the store from RocksDB");
    }
    private Table table(String name) {
        check();
        RowRules.name(name);
        var table = tables.get(name);
        if (table == null) throw new NoSuchElementException("Unknown table: " + name);
        return table;
    }

    public TableSchema create(CreateTableRequest request) throws IOException {
        check();
        if (tables.containsKey(request.getTable())) throw new DuplicateTable(request.getTable());
        var schema = RowRules.define(request, nextId);
        nextId = Math.incrementExact(nextId);
        try (var batch = new WriteBatch(); var options = new WriteOptions()) {
            batch.put(RocksKey.VERSION, counter());
            batch.put(RocksKey.schema(schema.getTableId()), schema.toByteArray());
            disk.write(options, batch);
        } catch (RocksDBException error) { throw new IOException(error); }
        ready = false;
        tables.put(schema.getTable(), new Table(schema, new ArrowTable(schema)));
        ready = true;
        return schema;
    }

    public void drop(String name) throws IOException {
        var table = table(name);
        long id = table.schema().getTableId();
        // Atomic range deletion cannot touch another table's rows.
        try (var batch = new WriteBatch(); var options = new WriteOptions()) {
            batch.delete(RocksKey.schema(id));
            batch.deleteRange(RocksKey.row(id, ""), RocksKey.row(id + 1, ""));
            disk.write(options, batch);
        } catch (RocksDBException error) { throw new IOException(error); }
        tables.remove(name).data().close();
    }

    public TableList list() {
        check();
        var result = TableList.newBuilder();
        for (var table : tables.values()) result.addTables(table.schema());
        return result.build();
    }
    public TableSchema schema(String name) { return table(name).schema(); }

    public void save(String name, Row row) throws IOException {
        var t = table(name);
        try {
            disk.put(RocksKey.row(t.schema().getTableId(), row.getId()), row.toByteArray());
        } catch (RocksDBException error) { throw new IOException(error); }
        ready = false;
        t.data().put(row);
        ready = true;
    }

    public void remove(String name, String id) throws IOException {
        var t = table(name);
        try {
            disk.delete(RocksKey.row(t.schema().getTableId(), id));
        } catch (RocksDBException error) { throw new IOException(error); }
        ready = false;
        t.data().delete(id);
        ready = true;
    }

    public Row find(String name, String id) { return table(name).data().find(id); }
    public SelectResult select(SelectRequest query) {
        return table(query.getTable()).data().select(query, scanner);
    }
    public TableStats stats(String name) { return table(name).data().stats(); }
    public void maintain(String name, CompactionConfig config, CompactionResult.Builder report) {
        table(name).data().compact(config, report);
    }
    public void close() {
        ready = false;
        try (disk; scanner) {
            for (var table : tables.values()) table.data().close();
            tables.clear();
        }
    }
}
