# MiniDB

Use JDK 25. Run `./gradlew clean test` and then `./gradlew run`. The wrapper
downloads Gradle 9.9.4. Arrow 20 can print a Java Unsafe deprecation warning.
The local plaintext server listens on 127.0.0.1 port 50051. Stop with Ctrl+C.
Reuse the same directory across restarts. RocksDB creates `data/` relative to the working directory.

## Try it

From another terminal in this repository, with grpcurl installed:

```sh
rpc() {
  grpcurl -plaintext -import-path src/main/proto -proto database.proto \
    -d "$2" 127.0.0.1:50051 "lab.Table/$1"
}
rpc Put '{"id":"book","name":"Java","count":3,"price":12.5,"active":true}'
rpc Get '{"id":"book"}'
rpc Put '{"id":"book","name":"Java","count":2,"price":12.5,"active":true}'
rpc Get '{"id":"book"}'
```

Restart and repeat Get. Without grpcurl, see the Java client in
[StoreTest](src/test/java/lab/StoreTest.java).

## Follow one request

1. [database.proto](src/main/proto/database.proto) defines a single table.
   The client supplies a nonblank string ID. Put inserts or replaces the
   whole row. Omitted fields take protobuf defaults. No joins or SQL.
2. [Main](src/main/java/lab/Main.java) maps the generated RPCs to Java calls.
   Blank IDs return INVALID_ARGUMENT and absent keys return NOT_FOUND.
3. [Store](src/main/java/lab/Store.java) opens RocksDB and loads every stored
   Protobuf row into [ArrowTable](src/main/java/lab/ArrowTable.java) before
   accepting requests. A failed load prevents startup. The existing per-ID
   RocksDB format is unchanged.
4. Put writes the full row under its UTF-8 ID in RocksDB first. Arrow appends
   name, count, price and active to four vectors and updates the ID → position
   map. Appending avoids moving other variable-length strings.
5. Get uses the map to reconstruct one row from Arrow. Select visits each
   current position once. [Filters](src/main/java/lab/Filters.java) reads
   individual columns at that position. Only matches become Protobuf rows.
   Neither read path calls RocksDB.

**Why the index matters.** Put book at price 30, then replace it at price 70.
The price vector contains both values, but the map points only to the second
slot. A price below 50 must no longer match. Iterating all physical slots would
return stale data. Try this in the test named
`onlyLatestVersionMatchesBeforeAndAfterRestart`.

This educational service uses default RocksDB write options. The restart test
covers orderly shutdown only. There is no authentication or schema migration.

## Previous experiment

At Git revision 1308c5d, two Spring Boot modules explored Arrow streams,
RocksDB, JSON and column filtering. InsertProcessor read a collection and
rewrote its stream for each insert. The new one-key-per-row format avoids
rewriting unrelated records. Existing collection files are incompatible.

## Select rows

Use the rpc function above. This example returns active Java or Kafka books
with at least two copies, sorted by RocksDB key (UTF-8 ID bytes).

```sh
rpc Select '{}'
rpc Select '{
  "name": {"values":[{"text":"Java"},{"text":"Kafka"}]},
  "count": {"type":"GTE","values":[{"integer":2}]},
  "active": {"values":[{"flag":true}]}
}'
rpc Select '{"price":{"type":"LT","values":[{"decimal":20.0}]}}'
rpc Select '{"name":{"ne":true,"values":[{"text":"Java"},{"text":"Kafka"}]}}'
```

Fields combine with AND. EQ (default) checks membership. With ne=true it
excludes all listed values. LT, LTE, GT and GTE take one operand. The active
field supports EQ only. Negation applies after comparison. Strings use Java
case-sensitive ordering and prices use Double.compare semantics. Invalid
filters return INVALID_ARGUMENT. An empty rows list means no matches.

## Limitations and practical workarounds

- **Memory and startup.** All rows must fit in one Arrow batch. Budget for
  native buffers, vector growth, RocksDB memory, the Java ID map and results.
  The old 1,024-slot eviction and 8 KiB bypass are gone. Use small datasets,
  monitor heap and native memory, and leave headroom for startup and updates.
  One large string column can exhaust vector capacity even with free RAM.
- **Frequent updates.** Obsolete slots consume space until restart. A clean
  restart reloads only current versions. This helps with update churn but
  cannot shrink the live dataset. A future compactor could copy current slots
  into fresh vectors and swap the index under the lock.
- **Query cost.** Each Select checks all live IDs and sorts matches by UTF-8
  ID. It evaluates one position at a time. A single store lock blocks other
  requests during the scan. Use selective predicates to reduce result size.
  They do not reduce the number of IDs visited. One unary response must fit
  in memory and within gRPC message limits.
- **Write failures.** The lock serializes access but cannot roll back a
  successful RocksDB write if Arrow fails. The store then rejects requests.
  Resolve memory pressure, reopen and check the ID before retrying. Default
  write options do not guarantee survival of a power failure.

## Future improvement — Arrow batch-based query execution

This is a design for tables larger than RAM. It is not implemented.

1. Keep RocksDB authoritative. Use direct key lookups for Get and optionally
   cache hot rows. Avoid loading the entire table at startup.
2. Open a consistent RocksDB snapshot for Select. Walk its keys in order and
   decode records into a temporary Arrow batch. Cap both rows and bytes.
   Define a separate policy for a single record larger than the byte budget.
3. Apply the same column filters to the batch. Emit matches in key order
   through a server-streaming RPC with backpressure or bounded pages.
4. Release or reuse buffers only after consumers finish with them. Repeat
   until exhausted. Close the iterator, snapshot and buffers on cancellation
   and failure as well as success.

This bounds query working memory only if output is also bounded. It trades
startup and resident memory for repeated RocksDB reads and Protobuf decoding.
Compare both implementations on identical data for result equality, peak
memory, startup time, time to first row and total scan time before switching.
