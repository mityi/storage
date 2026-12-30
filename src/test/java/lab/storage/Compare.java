package lab.storage;

import java.nio.file.Files;
import java.sql.*;
import java.util.*;
import java.util.concurrent.Callable;
import lab.*;
import lab.application.Store;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import static lab.Books.*;

// Same Java response for every engine. Exclude setup, writes and network time.
public class Compare {
    private static final List<Row> data = new ArrayList<>();
    private static final Map<String,Object> expected = new LinkedHashMap<>();
    private static volatile Object sink;

    public static void main(String[] args) throws Exception {
        System.out.println("engine,query,round,ms");
        var random = new Random(42);
        for (int i = 0; i < 10000; i++) {
            data.add(book("book-" + i).putFields("name", text(i % 10 == 0 ? "Java" : "Title " + i))
                    .putFields("count", number(i)).putFields("active", flag(random.nextBoolean()))
                    .putFields("price", price(random.nextDouble() * 100)).build());
        }
        runMiniDB();
        runSql("SQLite", "jdbc:sqlite::memory:");
        runSql("DuckDB", "jdbc:duckdb:");
    }

    private static void runMiniDB() throws Exception {
        String path = Files.createTempDirectory("minidb-compare-").toString();
        try (var store = new Store(new RocksArrowRepository(path))) {
            store.create(CREATE);
            for (var row : data) store.put("books", row);
            expected.put("get", data.get(5432));
            time("MiniDB", "get", () -> store.get("books", "book-5432"));
            var queries = ScanBenchmark.queries();
            queries.put("clustered", query().addWhere(Condition.newBuilder().setField("count")
                    .setType(Condition.Type.GTE).addValues(number(9900))).build());
            for (String name : List.of("all", "price99", "top10", "clustered")) {
                var query = queries.get(name);
                expected.put(name, store.select(query));
                time("MiniDB", name, () -> store.select(query));
            }
        } finally {
            try (var options = new Options()) { RocksDB.destroyDB(path, options); }
        }
    }

    private static void runSql(String engine, String url) throws Exception {
        try (var db = DriverManager.getConnection(url); var statement = db.createStatement()) {
            System.err.println(engine + " " + db.getMetaData().getDatabaseProductVersion());
            statement.execute("CREATE TABLE books(id VARCHAR PRIMARY KEY,title VARCHAR,qty INTEGER,price DOUBLE,active BOOLEAN)");
            db.setAutoCommit(false);
            try (var insert = db.prepareStatement("INSERT INTO books VALUES(?,?,?,?,?)")) {
                for (var row : data) {
                    insert.setString(1, row.getId());
                    insert.setString(2, row.getFieldsOrThrow("name").getText());
                    insert.setInt(3, row.getFieldsOrThrow("count").getInteger());
                    insert.setDouble(4, row.getFieldsOrThrow("price").getDecimal());
                    insert.setBoolean(5, row.getFieldsOrThrow("active").getFlag());
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            db.commit();
            db.setAutoCommit(true);
            queries(db, engine);
            if (engine.equals("SQLite")) {
                statement.execute("CREATE INDEX price_id ON books(price,id)");
                queries(db, "SQLite+index");
            }
        }
    }

    private static void queries(Connection db, String engine) throws Exception {
        for (String name : expected.keySet()) {
            String tail = switch (name) {
                case "get" -> "WHERE id=?";
                case "all" -> "ORDER BY id";
                case "price99" -> "WHERE price>99 ORDER BY id";
                case "clustered" -> "WHERE qty>=9900 ORDER BY id";
                case "top10" -> "ORDER BY price,id LIMIT 10";
                default -> throw new AssertionError();
            };
            try (var p = db.prepareStatement("SELECT id,title,qty,price,active FROM books " + tail)) {
                if (name.equals("get")) p.setString(1, "book-5432");
                time(engine, name, () -> {
                    try (var results = p.executeQuery()) {
                        if (name.equals("get")) {
                            results.next();
                            return read(results);
                        }
                        var rows = SelectResult.newBuilder();
                        while (results.next()) rows.addRows(read(results));
                        return rows.build();
                    }
                });
            }
        }
    }

    private static Row read(ResultSet r) throws SQLException {
        return Row.newBuilder().setId(r.getString(1)).putFields("name", text(r.getString(2)))
                .putFields("count", number(r.getInt(3))).putFields("price", price(r.getDouble(4)))
                .putFields("active", flag(r.getBoolean(5))).build();
    }

    private static void time(String engine, String name, Callable<Object> run) throws Exception {
        if (!expected.get(name).equals(run.call())) throw new AssertionError(engine + " " + name);
        int reps = name.equals("get") ? 200 : 3;
        for (int round = -35; round < 25; round++) {
            long start = System.nanoTime();
            for (int i = 0; i < reps; i++) sink = run.call();
            double ms = (System.nanoTime() - start) / 1e6 / reps;
            if (round >= 0) System.out.printf(Locale.ROOT, "%s,%s,%d,%.6f%n", engine, name, round, ms);
        }
    }
}
