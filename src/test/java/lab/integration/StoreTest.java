package lab.integration;

import java.io.IOException;
import lab.*;
import lab.application.Store;
import lab.storage.RocksArrowRepository;
import org.junit.*;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.RocksDB;
import static lab.Books.*;
import static org.junit.Assert.*;

public class StoreTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    @Test public void tablesSurviveRestartAndDropIsIsolated() throws Exception {
        String path = temp.newFolder().toString();
        String id = "shared/猫";
        Row book = book(id).putFields("name", text("猫".repeat(4000))).build();
        var users = CreateTableRequest.newBuilder().setTable("users").addFields(field("age", DataType.INT)).build();
        Row user = Row.newBuilder().setId(id).putFields("age", number(28)).build();
        try (var store = new Store(new RocksArrowRepository(path))) {
            store.create(CREATE);
            store.create(users);
            store.put("users", user);
            store.put("books", book);
        }
        try (var store = new Store(new RocksArrowRepository(path))) {
            assertEquals(2, store.list().getTablesCount());
            assertEquals(book, store.get("books", id));
            assertEquals(user, store.get("users", id));
            long oldId = store.describe("books").getTableId();
            store.drop("books");
            assertTrue(store.create(CREATE).getTableId() > oldId);
            assertNull(store.get("books", id));
            assertEquals(0, store.meta("books").getCurrent().getLiveRows());
        }
        try (var store = new Store(new RocksArrowRepository(path))) {
            assertNull(store.get("books", id));
            assertEquals(user, store.get("users", id));
            assertEquals(1, store.meta("users").getCurrent().getLiveRows());
        }
    }

    @Test public void dropDoesNotDeleteAdjacentTablesOrRecycledIds() throws Exception {
        String path = temp.newFolder().toString();
        var row = Row.newBuilder().setId("same").build();
        try (var store = new Store(new RocksArrowRepository(path))) {
            for (String name : java.util.List.of("a", "ab", "abc")) {
                store.create(CreateTableRequest.newBuilder().setTable(name).build());
                store.put(name, row);
            }
            store.drop("ab");
        }
        try (var store = new Store(new RocksArrowRepository(path))) {
            assertEquals(row, store.get("a", "same"));
            assertEquals(row, store.get("abc", "same"));
            assertThrows(java.util.NoSuchElementException.class, () -> store.describe("ab"));
            var recreated = store.create(CreateTableRequest.newBuilder().setTable("ab").build());
            assertEquals(4, recreated.getTableId());
            assertNull(store.get("ab", "same"));
        }
    }

    @Test public void unversionedDatabaseIsLeftIntact() throws Exception {
        RocksDB.loadLibrary();
        String path = temp.newFolder().toString();
        byte[] key = "legacy".getBytes();
        byte[] value = {1, 2, 3};
        try (var db = RocksDB.open(path)) { db.put(key, value); }
        assertThrows(IOException.class, () -> new RocksArrowRepository(path));
        try (var db = RocksDB.open(path)) { assertArrayEquals(value, db.get(key)); }
    }

    @Test public void partialUpdatesPreserveOtherFields() throws Exception {
        String path = temp.newFolder().toString();
        var original = book("a").putFields("name", text("big")).putFields("active", flag(true)).build();
        var expected = original.toBuilder().putFields("active", flag(false)).build();
        try (var store = new Store(new RocksArrowRepository(path))) {
            store.create(CREATE);
            store.put("books", original);
            assertEquals(expected, store.update(patch("a").putFields("active", flag(false)).build()));
            assertEquals(java.util.List.of(expected), store.select(query().build()).getRowsList());
        }
        try (var store = new Store(new RocksArrowRepository(path))) {
            assertEquals(expected, store.delete("books", "a"));
        }
        try (var store = new Store(new RocksArrowRepository(path))) {
            assertNull(store.get("books", "a"));
        }
    }
}
