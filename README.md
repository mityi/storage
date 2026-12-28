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
   visits live positions and builds named rows only for matches. Zero or one
   batch runs on the caller. Multiple batches use a virtual thread per batch.
   Workers finish before the lock is released. Sorting and paging are global.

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
| 10,000 | all | 4.457 | 2.299 | 3.171 |
| 10,000 | price50 | 2.078 | 2.195 | 2.326 |
| 10,000 | active | 2.444 | 2.308 | 2.127 |
| 10,000 | name | 0.678 | 0.691 | 0.727 |
| 10,000 | price99 | 0.167 | 0.170 | 0.158 |
| 10,000 | top10 | 8.202 | 6.754 | 7.423 |
| 100,000 | all | 42.851 | 25.327 | 26.350 |
| 100,000 | price50 | 21.639 | 12.147 | 12.738 |
| 100,000 | active | 19.716 | 9.702 | 9.314 |
| 100,000 | name | 6.654 | 2.188 | 2.265 |
| 100,000 | price99 | 1.790 | 0.531 | 0.555 |
| 100,000 | top10 | 114.901 | 96.814 | 100.174 |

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

## Limits and future work

- All tables and indexes must fit in memory. Loading costs grow with total
  rows. A row-count cap does not bound string bytes. Future work includes
  memory budgets, eviction and snapshot-based scans of disk-backed batches.
- Select visits all live rows and sorts all matches before limiting. Large
  responses can exceed gRPC limits. Batch min/max statistics, secondary
  indexes, Top-K selection and bounded streaming are possible next steps.
- The global lock makes operations simple but serializes independent tables.
  Per-table locks would need safe coordination with DropTable and shutdown.
- The default RocksDB write options do not guarantee survival of power loss.
  Tests cover orderly restart. No schema migration, cluster or replica protocol
  is implemented. IPC remains a local experiment.
