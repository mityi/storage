package lab;

import com.google.protobuf.InvalidProtocolBufferException;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

final class Store implements AutoCloseable {
    private final RocksDB disk;
    private final ArrowTable table;
    private boolean closed;
    private boolean ready;

    Store(String directory) throws RocksDBException, InvalidProtocolBufferException {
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
                    validate(row.getId());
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

    private void validate(String id) {
        if (id.isBlank()) throw new IllegalArgumentException("Provide a nonblank ID");
    }

    private void requireReady() {
        if (!ready) throw new IllegalStateException("Store unavailable. Reopen from RocksDB.");
    }

    // One lock prevents readers from observing a partially applied write.
    synchronized void put(Row row) throws RocksDBException {
        requireReady();
        validate(row.getId());
        disk.put(row.getIdBytes().toByteArray(), row.toByteArray());
        // If Arrow fails after persistence, block further requests until restart.
        ready = false;
        table.put(row);
        ready = true;
    }

    // Keep the lock across the entire read-modify-write.
    synchronized Row update(UpdateRow patch) throws RocksDBException {
        if (!patch.hasName() && !patch.hasCount() && !patch.hasPrice() && !patch.hasActive())
            throw new IllegalArgumentException("Provide at least one field to update");
        Row current = get(patch.getId());
        if (current == null) return null;

        var builder = current.toBuilder();
        if (patch.hasName()) builder.setName(patch.getName());
        if (patch.hasCount()) builder.setCount(patch.getCount());
        if (patch.hasPrice()) builder.setPrice(patch.getPrice());
        if (patch.hasActive()) builder.setActive(patch.getActive());
        Row updated = builder.build();
        put(updated);
        return updated;
    }

    synchronized Row delete(String id) throws RocksDBException {
        Row current = get(id);
        if (current == null) return null;
        disk.delete(current.getIdBytes().toByteArray());
        ready = false;
        table.delete(id);
        ready = true;
        return current;
    }

    synchronized Row get(String id) {
        requireReady();
        validate(id);
        return table.find(id);
    }

    synchronized SelectResult select(SelectRow query) {
        requireReady();
        return table.select(query);
    }

    public synchronized void close() {
        if (closed) return;
        closed = true;
        ready = false;
        try (disk) { table.close(); }
    }
}
