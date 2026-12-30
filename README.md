# MiniDB — dynamic tables (stage 4.7)

MiniDB is a single-node Java 25 learning database. Define a schema over gRPC,
store complete Protobuf rows in RocksDB and query typed Arrow columns in RAM.
Each table has its own schema, index, batches, allocator and compaction history.

## Compatibility and startup

**Breaking change.** Regenerate clients from [database.proto](src/main/proto/database.proto).
The server starts with an empty catalog in `data-v2/` by default. Previous
single-table files in `data/` are left alone. To choose another directory,
set `MINIDB_DATA` before startup. A nonempty unversioned database is rejected.
There is no automatic migration. Keep the original data and use the previous
version to export rows before importing them into a newly created table.

```sh
./gradlew clean test
./gradlew run
```

The server listens on 127.0.0.1:50051 without authentication or TLS. Stop it
with Ctrl+C. Arrow 20 can print a Java Unsafe deprecation warning.

## Try two tables

In another terminal at the project root, define this helper with grpcurl
installed. Run the creation commands once per fresh database.

```sh
rpc() {
  grpcurl -plaintext -import-path src/main/proto -proto database.proto \
    -d "$2" 127.0.0.1:50051 "lab.$1"
}

rpc Catalog/CreateTable '{
  "table":"books",
  "fields":[
    {"name":"name","type":"STRING"},
    {"name":"count","type":"INT"},
    {"name":"price","type":"DOUBLE"},
    {"name":"active","type":"BOOLEAN"}
  ]
}'
rpc Catalog/CreateTable '{"table":"users","fields":[{"name":"age","type":"INT"}]}'
rpc Catalog/ListTables '{}'
rpc Catalog/DescribeTable '{"table":"books"}'

rpc Table/Put '{"table":"books","row":{"id":"a","fields":{
  "name":{"text":"Java"},"count":{"integer":3},
  "price":{"decimal":42.5},"active":{"flag":true}
}}}'
rpc Table/Put '{"table":"users","row":{"id":"a","fields":{"age":{"integer":28}}}}'
rpc Table/Get '{"table":"users","id":"a"}'
rpc Table/Update '{"table":"books","id":"a","fields":{"count":{"integer":0}}}'
rpc Table/Get '{"table":"books","id":"a"}'
rpc Table/Select '{"table":"books"}'
rpc Table/Meta '{"table":"books"}'
```

Restart and repeat ListTables and Get. Both rows have ID `a` and remain
independent. [MutationTest](src/test/java/lab/integration/MutationTest.java)
shows the generated Java client.

**Destructive examples.** Delete returns the removed record. DropTable
permanently deletes a schema and its rows. Recreating the same name starts
empty with a new internal table ID. Only run these on disposable examples.

```sh
rpc Table/Delete '{"table":"books","id":"a"}'
rpc Catalog/DropTable '{"table":"users"}'
```

## Schema and write rules

- Table and field names match `[A-Za-z_][A-Za-z0-9_]*` and are case-sensitive.
  Field names must be unique. All spellings of `id` are reserved.
- CreateTable adds a STRING primary key called `id` at column zero. The
  client supplies a nonblank string in Row.id, outside the fields map.
  The server-generated numeric tableId identifies a table across restarts.
- Put inserts or replaces the full row. Every declared field must be present
  with exactly the declared type. No nulls, defaults or implicit conversions.
  The Value keys for STRING, INT, DOUBLE and BOOLEAN are respectively
  `text`, `integer` (int32), `decimal` (double) and `flag`.
- Update requires an existing ID and at least one mutable field. Omitted
  fields stay unchanged. Explicit zero, false and empty strings are valid.
- Duplicate tables return ALREADY_EXISTS. Unknown tables or missing Get,
  Update and Delete targets return NOT_FOUND. Invalid requests return
  INVALID_ARGUMENT. Select with no matches returns an empty result.
- Schemas are immutable. ALTER TABLE, joins and SQL parsing are deferred.

## Filters, ordering and pagination

```sh
rpc Table/Select '{
  "table":"books",
  "where":[
    {"field":"price","type":"GTE","values":[{"decimal":20}]},
    {"field":"price","type":"LTE","values":[{"decimal":50}]},
    {"field":"name","ne":true,"values":[{"text":"Go"},{"text":"SQL"}]},
    {"field":"active","values":[{"flag":true}]}
  ],
  "order":[{"field":"price","direction":"DESC"},{"field":"name"}],
  "limit":{"offset":0,"count":10}
}'
```

Conditions combine with AND, including repeated bounds on one field. EQ
(default) means membership in a nonempty list. LT, LTE, GT and GTE take one
operand. Boolean fields support EQ only. Negation applies to the whole condition.
Names in conditions and order clauses refer to the selected schema, including
id. Strings compare case-sensitively with Java ordering. ID sorting uses UTF-8
byte order. Numbers use Java integer and Double.compare semantics.

Sort keys apply in request order, ascending by default. ID ascending breaks
ties. Skip offset rows before returning count rows. Both must be nonnegative.
Omit count for all remaining rows. Zero count returns no rows. Concurrent
writes between requests may change page boundaries.

## Follow the code

1. [Main](src/main/java/lab/Main.java) wires [CatalogEndpoint](src/main/java/lab/grpc/CatalogEndpoint.java)
   and [TableEndpoint](src/main/java/lab/grpc/TableEndpoint.java) to one
   [Store](src/main/java/lab/application/Store.java). The store lock covers
   catalog changes, read-modify-write, queries, maintenance and shutdown.
2. [RowRules](src/main/java/lab/domain/RowRules.java) checks schema names,
   reserved IDs and typed values. [TableRepository](src/main/java/lab/application/TableRepository.java)
   separates operations from persistence.
3. [RocksArrowRepository](src/main/java/lab/storage/RocksArrowRepository.java)
   uses one RocksDB database. [RocksKey](src/main/java/lab/storage/RocksKey.java)
   separates the versioned counter, schemas and data. A row key has a type
   byte, an eight-byte big-endian table ID and UTF-8 row ID. Create writes the
   schema and next ID together. Drop atomically removes the schema and the
   table's key range. Startup restores schemas before validating and loading
   rows. Writes persist first, then update Arrow. If a memory write fails,
   restart before serving more requests.
4. [ArrowSchemaFactory](src/main/java/lab/storage/ArrowSchemaFactory.java)
   maps declared types to VarCharVector, IntVector, Float8Vector and BitVector.
   [ArrowTable](src/main/java/lab/storage/ArrowTable.java) keeps an ID →
   (batch ID, position) index. [ArrowBatch](src/main/java/lab/storage/ArrowBatch.java)
   holds up to 1,024 written slots. Replacements append and invalidate the old
   slot. Deletes clear the live bit. Get follows the current pointer.
5. [Filters](src/main/java/lab/storage/Filters.java) resolves column positions
   once per query, even for empty tables. [BatchScanner](src/main/java/lab/storage/BatchScanner.java)
   scans surviving batches, using a virtual thread per batch when more than one
   survives. Workers finish before the store lock is released.

## Stage 5 — query execution

Follow [ArrowTable.select](src/main/java/lab/storage/ArrowTable.java) for
the full path. The RPC and persisted format stay the same.

1. **Batch pruning.** [Bounds](src/main/java/lab/storage/Bounds.java) keeps
   a minimum and maximum for each column, including ID. Appends widen them.
   A batch is skipped if any AND condition cannot match. A surviving batch
   still needs exact filtering. For example, count >= 9900 skips nine batches
   if 10,000 rows arrive in count order. Random prices spread across every
   batch may yield no skips. Deletes can leave conservative bounds until
   compaction. Reload and compaction rebuild bounds as they append. IPC
   imports without statistics fall back to scanning.
2. **Top-K.** For a limited query, workers return a bitmap of matching
   positions per surviving batch. [Page](src/main/java/lab/storage/Page.java)
   uses a single worst-first heap of references to Arrow slots. For LIMIT 10
   OFFSET 5, K is 15. Each candidate competes with the worst retained slot.
   The final ten are read in reverse heap order, leaving five skipped slots.
   The comparator follows all requested directions and breaks ties by ID.
3. **Delayed materialization.** Comparisons access Arrow sort columns directly.
   Only the final page becomes full Protobuf rows. Without pagination all
   matches are returned, so workers build rows directly and the caller sorts
   the complete result. LIMIT 0 validates the request and skips the scan.

With M matches, the heap retains up to min(M, K) slots and takes O(M log(K+1))
comparison work for positive K. Workers still scan surviving batches and
allocate match bitmaps. Deep offsets and offset-only requests can retain most
or all matches. String comparisons can allocate decoded strings. The bounds
also add write work and Java heap use outside the Arrow allocator metric.

[QueryPlanTest](src/test/java/lab/storage/QueryPlanTest.java) checks pruning
boundaries, negation, special floating-point values, updates and page equality
against full sorting before and after compaction.


## Background compaction

One scheduler serves all tables. Each check starts after a fixed delay,
rotates the first table and shares a single source-batch budget across tables.
A busy table cannot consume every turn. Meta reports the requested table's
current stats, effective settings, last check and last compaction. Idle checks
preserve the previous result. History resets after restart or table recreation.

| Environment variable | Default | Meaning |
| --- | ---: | --- |
| MINIDB_COMPACT_INTERVAL_MS | 30000 | Positive delay between passes |
| MINIDB_COMPACT_RATIO | 0.5 | Minimum obsolete fraction per batch in (0, 1] |
| MINIDB_COMPACT_MAX_BATCHES | 4 | Positive source-batch limit per pass |

The worker skips a partially filled live writer, discards empty batches,
packs live rows into replacement vectors and stages updated pointers before
publication. Stable batch IDs preserve unaffected pointers. Only Arrow
changes. Readers and writers wait during maintenance. Allocated bytes cover
Arrow buffers only. Fragmentation divides obsolete slots by written slots.
A pass needs temporary space for replacement vectors and an index copy.

## Reproduce the benchmarks

The [Books fixture](src/test/java/lab/Books.java) creates the four-column
example through the same schema rules as clients. Named Protobuf values add
allocation and wire overhead, so earlier fixed-schema timings no longer apply.

```sh
./gradlew -q benchmark > scans.csv
./gradlew -q transferBenchmark > transfers.csv
# Optional custom live row counts, with sufficient heap and native memory
./gradlew -q benchmark --args="1024 10000"
./gradlew -q transferBenchmark --args="1024 10000"
```

[ScanBenchmark](src/test/java/lab/storage/ScanBenchmark.java) compares three
scan strategies on identical tables, including reconstruction and sorting.
It checks complete result equality, rotates execution order and takes nine
samples after three warm-ups. [TransferBenchmark](src/test/java/lab/storage/TransferBenchmark.java)
compares framed Protobuf rows, repeated-row messages and Arrow IPC on TCP
loopback. Three warm-ups include a field-by-field round trip. Six timed runs
include encoding, transfer, decoding and building a scan-ready index. The
fragmented case adds one obsolete slot per live row. IPC packs live slots
before sending. These test-only benchmarks exclude gRPC and persistent writes.

### Local medians in milliseconds

Java 25.0.1, 12 JVM-visible processors, 4 GiB maximum heap.

| Rows | Query | Sequential | Virtual threads | Fixed pool |
| ---: | --- | ---: | ---: | ---: |
| 10,000 | all | 3.289 | 1.442 | 1.446 |
| 10,000 | price50 | 1.492 | 0.596 | 0.677 |
| 10,000 | active | 1.594 | 0.648 | 0.633 |
| 10,000 | name | 0.577 | 0.198 | 0.202 |
| 10,000 | price99 | 0.167 | 0.090 | 0.090 |
| 10,000 | top10 | 0.195 | 0.204 | 0.194 |
| 100,000 | all | 33.395 | 16.078 | 16.431 |
| 100,000 | price50 | 19.920 | 9.459 | 8.940 |
| 100,000 | active | 20.132 | 9.067 | 8.657 |
| 100,000 | name | 6.879 | 2.242 | 2.213 |
| 100,000 | price99 | 1.731 | 0.393 | 0.388 |
| 100,000 | top10 | 1.732 | 1.473 | 1.514 |


Transfer results below are from stage 4.7, before batch statistics were added.

| Live rows | Layout | Protobuf rows | Protobuf batches | Arrow IPC |
| ---: | --- | ---: | ---: | ---: |
| 1,024 | dense | 4.209 | 4.009 | 2.226 |
| 1,024 | fragmented | 2.035 | 2.315 | 1.762 |
| 10,000 | dense | 12.761 | 14.987 | 2.540 |
| 10,000 | fragmented | 12.224 | 11.605 | 4.456 |
| 100,000 | dense | 139.565 | 133.752 | 19.559 |
| 100,000 | fragmented | 143.633 | 141.309 | 38.656 |

price50 and price99 mean price above 50 and 99, active selects true,
name matches Java and top10 sorts by price ascending. The default runs stop
at 100,000 rows to bound temporary heap use. Larger sizes are opt-in.
Local medians cannot establish a 7 ms latency guarantee. Measure tail latency
with representative payloads and concurrent requests before deployment.

### SQLite and DuckDB comparison

Run `./gradlew -q compare > compare.csv` with Java 25. This task alone
resolves the SQLite and DuckDB JDBC drivers. [Compare](src/test/java/lab/storage/Compare.java)
uses 10,000 synthetic rows (seed 42), a temporary MiniDB directory and
in-memory SQL tables. It checks ordered Protobuf result equality before
timing. Both SQL engines have a primary key. SQLite+index adds (price,id).
The clustered query uses count >= 9900 with ascending insertion order.
The price99 filter has random input. Top10 orders by price then ID.

Milliseconds per call, median of 75 round averages across three fresh JVMs.
Each JVM ran 35 warm-up rounds then 25 measured rounds, with 200 repeated
same-key lookups or three selects per round. Before uses MiniDB revision
25a07f4 with the same harness. The SQL columns come from the stage 5 runs.

| Query | MiniDB before | MiniDB stage 5 | SQLite 3.51.1 | SQLite + index | DuckDB 1.4.3 |
| --- | ---: | ---: | ---: | ---: | ---: |
| get | 0.00088 | 0.00092 | 0.00267 | 0.00279 | 0.09778 |
| all | 1.53974 | 1.48708 | 9.66574 | 9.68706 | 9.87835 |
| price99 | 0.07287 | 0.08349 | 0.63165 | 0.63454 | 0.31081 |
| top10 | 5.22303 | 0.20475 | 0.41314 | 0.01272 | 0.42532 |
| clustered | 0.08449 | 0.04403 | 0.56664 | 0.56542 | 0.21419 |


Top10 took about 25 times less time with the bounded heap and delayed row
construction. SQLite with a matching index still wins because it can read
the first ten entries in order. Pruning roughly halved the clustered query
time. Random price99 rose from 0.073 to 0.083 ms. With only five warm-up
rounds its stage 5 medians ranged from 0.15 to 0.94 ms across JVMs.

These are single-client reads including JDBC conversion to Protobuf for SQL.
They exclude ingestion, network calls and index maintenance. Fixed engine
order, JIT compilation and garbage collection can affect results. Round
averages hide individual slow calls and cannot establish p99 latency.

## Limits and future work

- All tables and indexes must fit in memory. Loading costs grow with total
  rows. A row-count cap does not bound string bytes. Future work includes
  memory budgets, eviction and snapshot-based scans of disk-backed batches.
- No secondary indexes yet. Even Top-K examines all surviving live slots.
  Consider an ordered index for frequent sort keys and streaming for large
  responses that can exceed gRPC limits.
- The global lock makes operations simple but serializes independent tables.
  Per-table locks would need safe coordination with DropTable and shutdown.
- The default RocksDB write options do not guarantee survival of power loss.
  Tests cover orderly restart. No schema migration, cluster or replica protocol
  is implemented. IPC remains a local experiment.
