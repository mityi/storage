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
[StoreTest](src/test/java/lab/integration/StoreTest.java).

## Update and delete by ID

Run these after the example above. Put replaces a whole row or creates it.
Update changes only supplied fields of an existing row and returns the result.
Explicit zero, false and empty strings overwrite previous values. The ID
identifies the row and cannot be changed. Delete returns the removed row.

```sh
rpc Update '{"id":"book","count":0,"active":false}'
rpc Select '{"active":{"values":[{"flag":false}]}}'
rpc Delete '{"id":"book"}'
rpc Get '{"id":"book"}'  # NOT_FOUND
```

Update and Delete return NOT_FOUND for missing IDs. Blank IDs and updates
without fields return INVALID_ARGUMENT. The store holds one lock for the
whole operation. Delete removes the RocksDB key and the Arrow index entry.
Old slots from updates and deletes consume memory until compaction or restart.

## Where to make changes

[Main](src/main/java/lab/Main.java) wires the service together. Follow a
request from the gRPC endpoint through Store to the repository.

| Package | Responsibility |
| --- | --- |
| lab.grpc | TableEndpoint translates requests, responses and gRPC errors. |
| lab.application | [Store](src/main/java/lab/application/Store.java) serializes operations and depends on the [TableRepository](src/main/java/lab/application/TableRepository.java) interface. |
| lab.domain | [RowRules](src/main/java/lab/domain/RowRules.java) validates IDs and patches and applies partial updates without I/O. |
| lab.storage | RocksArrowRepository coordinates persistence and recovery. ArrowTable owns batches and pointers. Filters and BatchScanner execute queries. |

For a new update rule, start in RowRules. For scheduled compaction, see
ArrowTable and ArrowBatch in storage. Keep the operation lock in Store.
The generated Protobuf messages remain shared in lab to avoid duplicate
models. The network service name and persisted format stay unchanged.

Tests in lab.integration exercise the service and repository together.
Batch internals and the benchmark live under src/test/java/lab/storage.

## Follow one request

1. [database.proto](src/main/proto/database.proto) defines a single table.
   The client supplies a nonblank string ID. Put inserts or replaces the
   whole row. Omitted fields take protobuf defaults. No joins or SQL.
2. [TableEndpoint](src/main/java/lab/grpc/TableEndpoint.java) maps the generated RPCs to Java calls.
   Blank IDs return INVALID_ARGUMENT and absent keys return NOT_FOUND.
3. [RocksArrowRepository](src/main/java/lab/storage/RocksArrowRepository.java) opens RocksDB and loads every stored
   Protobuf row into [ArrowTable](src/main/java/lab/storage/ArrowTable.java) before
   accepting requests. A failed load prevents startup. The existing per-ID
   RocksDB format is unchanged.
4. Put writes the full row to RocksDB and appends it to the last Arrow
   batch. Update merges the supplied fields with the current row and uses
   the same write path.
5. Get follows the ID index. Select walks the live slots of each batch.
   [Filters](src/main/java/lab/storage/Filters.java) checks column values before
   building matching Protobuf rows. Neither read path calls RocksDB.

## How the in-memory table works

[ArrowTable](src/main/java/lab/storage/ArrowTable.java) owns one allocator and a list
of [ArrowBatch](src/main/java/lab/storage/ArrowBatch.java) objects. Each batch owns
five vectors (id, name, count, price, active) and a BitSet. A set bit marks
a current row. Arrow's own validity buffers describe individual field nulls.

Each batch holds **1,024 physical slots**. The next append starts a new
batch. [RowPointer](src/main/java/lab/storage/RowPointer.java) records the zero-based
batch ID and slot. The ID map and bitmap must agree after each write.

| Operation on book | Pointer | Batch 0 slot 1023 | Batch 1 slot 0 |
| --- | --- | --- | --- |
| Fill the last slot with book | (0, 1023) | live | unused |
| Update book | (1, 0) | cleared | live |
| Delete book | absent | cleared | cleared |

Get follows the pointer directly. Select uses nextSetBit to skip deleted
and superseded rows, even in older batches. Results from all batches are
sorted together before pagination. Restart rebuilds both structures from
current RocksDB records, so physical coordinates can change.

Run `./gradlew test --tests lab.storage.BatchTest` to follow the boundary cases in
[BatchTest](src/test/java/lab/storage/BatchTest.java).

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

## Order and limit

Select the second and third active books by descending price. For equal
prices, sort by name ascending, then by ID ascending.

```sh
rpc Select '{
  "active":{"values":[{"flag":true}]},
  "order":[{"field":"PRICE","direction":"DESC"},{"field":"NAME"}],
  "limit":{"offset":1,"count":2}
}'
```

Select filters first, sorts in the order listed, skips offset rows and
returns up to count rows. Fields are ID, NAME, COUNT, PRICE and ACTIVE.
ASC is the default direction. DESC reverses only its own column. Names
use case-sensitive Java ordering, false precedes true, and IDs use UTF-8
byte order. ID ascending breaks ties and is the default without order.

Offset defaults to zero. Omit count for all remaining rows. Zero count
or an offset past the last match returns an empty result. Negative values
and unknown order enums return INVALID_ARGUMENT. Each page is a separate
request, so intervening writes can shift rows across pages.

## Stage 3.5 — parallel scans

Run `./gradlew run`. [BatchScanner](src/main/java/lab/storage/BatchScanner.java)
chooses on every Select. Zero batches return no rows. One batch runs on the
calling thread. With two or more batches, each batch gets a virtual thread
and a private result list. The server no longer reads `MINIDB_SCAN_MODE`.

The decision uses physical batch count. Updates can create a second batch
even with few live rows. Deleted slots remain allocated until compaction or restart.
The caller waits for every worker even on failure, merges results in batch
order, then sorts and paginates globally. The store lock still serializes
client requests. Only scanning runs in parallel.

### Reproduce the comparison

Only the benchmark and tests force individual strategies. They compare
sequential scans, a virtual thread per batch and a fixed platform-thread
pool sized to the JVM processor count. The measurements below are from
the original three-mode run. They do not measure the one-to-two batch
crossover.

```sh
./gradlew -q benchmark > results.csv
```

[ScanBenchmark](src/test/java/lab/storage/ScanBenchmark.java) uses Java 25, a 4 GiB
maximum heap and the same populated Arrow table for all modes. This local run
used Temurin 25.0.1 and 12 available processors. Seed 42 generates uniform
prices in [0,100) and random flags. Every tenth name is Java. The datasets
occupy 10, 98 and 977 batches. Each query checks complete ordered results
against sequential execution before timing. Each mode gets three warm-up
rounds and nine measured rounds with rotating first position. At 10,000 rows
each sample averages ten calls. Larger samples time one call.

Median milliseconds per Select, including reconstruction, merge, global sort
and pagination. The harness excludes startup, RocksDB, RPC and serialization.
price50 and price99 mean strictly greater than 50 and 99 respectively. active
selects true, name selects Java, and top10 sorts by price ascending with limit 10.

| Rows | Query | Sequential | Virtual threads | Fixed pool |
| ---: | --- | ---: | ---: | ---: |
| 10,000 | all | 0.599 | 0.373 | 0.390 |
| 10,000 | price50 | 0.409 | 0.269 | 0.262 |
| 10,000 | active | 0.432 | 0.261 | 0.268 |
| 10,000 | name | 0.411 | 0.174 | 0.182 |
| 10,000 | price99 | 0.083 | 0.068 | 0.057 |
| 10,000 | top10 | 1.688 | 1.455 | 1.449 |
| 100,000 | all | 6.787 | 4.369 | 4.448 |
| 100,000 | price50 | 4.797 | 2.625 | 2.549 |
| 100,000 | active | 4.842 | 2.472 | 2.464 |
| 100,000 | name | 3.132 | 1.175 | 1.158 |
| 100,000 | price99 | 0.803 | 0.247 | 0.228 |
| 100,000 | top10 | 24.445 | 21.815 | 21.331 |
| 1,000,000 | all | 116.341 | 84.993 | 99.706 |
| 1,000,000 | price50 | 59.684 | 33.966 | 36.030 |
| 1,000,000 | active | 64.881 | 35.781 | 44.982 |
| 1,000,000 | name | 37.263 | 18.512 | 17.287 |
| 1,000,000 | price99 | 9.294 | 2.181 | 2.047 |
| 1,000,000 | top10 | 441.814 | 407.532 | 431.607 |

### What the timings cost

At one million rows, virtual threads reduced full-scan median latency by
27%. The fixed pool ran price99 about 4.5 times as fast as sequential.
For top10, every mode still builds and sorts a million matches before
discarding almost all of them. The best median improvement was only 8%.

Median process CPU milliseconds and heap allocation in decimal MB per call
at one million rows, shown as CPU ms / MB:

| Query | Sequential | Virtual threads | Fixed pool |
| --- | ---: | ---: | ---: |
| all | 354.5 / 305.6 | 426.7 / 326.3 | 528.0 / 326.0 |
| price99 | 9.3 / 3.1 | 17.8 / 3.8 | 15.7 / 3.5 |
| top10 | 564.2 / 249.2 | 609.1 / 269.9 | 1017.0 / 269.6 |

CPU time includes JVM background work and GC across cores. Heap allocations
measure cumulative JVM allocation during the call, excluding native Arrow
buffers. They do not measure peak resident memory. Parallel scans retain
partial lists until merge and can increase CPU and allocation costs.
Small batches can spend more time scheduling than scanning. No mode wins
every query. The two-batch cutoff is a simplicity choice.

These are single-JVM measurements on fresh tables without obsolete slots,
concurrent clients or cold starts. GC, JIT compilation and system load can
shift the medians. Recheck with representative data before tuning the cutoff.

## Stage 4 — automatic Arrow compaction

[Store](src/main/java/lab/application/Store.java) schedules one background
worker at startup and stops it on close. The first check waits one interval.
Each later check waits another interval after the preceding check finishes.
There is no manual trigger. Reads, writes and Meta never initiate compaction.

### Startup configuration

[CompactionSettings](src/main/java/lab/application/CompactionSettings.java)
reads environment variables once. Restart the server to change them.

| Variable | Default | Meaning |
| --- | ---: | --- |
| MINIDB_COMPACT_INTERVAL_MS | 30000 | Positive delay in milliseconds |
| MINIDB_COMPACT_RATIO | 0.5 | Minimum obsolete fraction per batch, greater than 0 and at most 1 |
| MINIDB_COMPACT_MAX_BATCHES | 4 | Positive maximum number of source batches per pass |

For roughly 10,000 rows, expect ten 1,024-slot batches at startup. The
defaults allow at most four source batches and 2,048 live copies per pass.
These are starting values. There is no 10,000-row cap. Invalid settings
fail startup before the server opens the database.

For a shorter observation interval, start the server with this command.

```sh
MINIDB_COMPACT_INTERVAL_MS=5000 MINIDB_COMPACT_RATIO=0.5 MINIDB_COMPACT_MAX_BATCHES=4 ./gradlew run
```

### Read the metadata

Use the rpc helper above, or run this command from the project directory.

```sh
grpcurl -plaintext -emit-defaults -import-path src/main/proto -proto database.proto \
  -d '{}' 127.0.0.1:50051 lab.Table/Meta
```

- **config** contains the effective settings. **current** describes the table
  at request time. Physical rows count written slots, including old versions.
  Fragmentation is obsolete / physical, or zero for an empty table.
  allocatedBytes measures Arrow allocator bytes, excluding Java heap and RocksDB.
- **lastCheckEpochMs** records when the worker acquired the lock for its
  latest check. Zero means no check yet. **lastCompaction** is absent until
  work occurs or a check fails. Idle checks preserve the previous result.
  History is in memory and resets on restart.
- **lastCompaction** includes startedEpochMs, durationMs, success, error,
  sourceBatches, copiedRows and before/after statistics. Compare before with
  after to measure this pass. Later writes can change current independently.
  Time excludes waiting for the lock. A caught runtime failure records the
  exception type and the scheduler retries at the next interval. Protobuf
  JSON may omit default fields and encodes int64 values as strings.

### How it works

[ArrowTable](src/main/java/lab/storage/ArrowTable.java) checks live bits
against written slots. Unused capacity never counts as obsolete. A partially
filled writable tail stays open unless entirely dead. Fully dead batches can
be dropped without copying. A sparse batch can be rewritten even when the
total batch count stays the same.

The worker copies live rows into fresh vectors and prepares a shallow copy
of the ID index with updated pointers. Stable batch IDs preserve pointers to
untouched batches. After all copies succeed, the worker publishes both maps
under the store lock and closes old buffers. Preparation failure discards
staged vectors. RocksDB data and its own compaction policy are untouched.

### Reproduce a background run

```sh
./gradlew test --tests lab.integration.CompactionTest
```

The test uses temporary storage and a 25 ms delay for the 10,000-row case.
It deletes 512 rows in each of two full batches and waits for the scheduler.
One local run copied 1,024 live rows in 3.82 ms. Timing and allocation vary.

| Metric | Before | After |
| --- | ---: | ---: |
| Live rows | 8,976 | 8,976 |
| Physical rows | 10,000 | 8,976 |
| Obsolete rows | 1,024 | 0 |
| Batches | 10 | 9 |
| Arrow bytes | 976,896 | 885,760 |


## Stage 4.5 — snapshot transfer experiment

Run from the repository root with Java 25. No running server or database is
needed. The harness opens an ephemeral loopback TCP port and uses a 4 GiB
maximum heap. The million-row cases need additional native memory.

```sh
./gradlew -q transferBenchmark > transfer.csv
./gradlew test --tests lab.storage.TransferCodecTest
```

[TransferBenchmark](src/test/java/lab/storage/TransferBenchmark.java) starts
with 1,024-slot MiniDB batches. Both layouts contain the same live records.
Dense batches have no holes. Fragmented batches alternate a stale version
and a live version, doubling physical slots. Source creation is untimed.
No compaction scheduler runs in this isolated experiment.

[TransferCodec](src/test/java/lab/storage/TransferCodec.java) compares three
uncompressed formats over the same persistent TCP connection.

- Protobuf rows use one length-prefixed Row per live record.
- Protobuf batches use one length-prefixed SelectResult per nonempty source
  batch. Both Protobuf paths reuse a coded stream and send one byte array
  per snapshot. There is no network round trip per row.
- Arrow IPC writes one schema and a record batch per nonempty source batch.
  Dense writes borrow vector buffers. Fragmented writes copy only live slots
  into temporary vectors because the Java live bitmap is outside Arrow.
  The receiver retains decoded Arrow buffers before advancing the reader.

### Local results

Median milliseconds from starting serialization to scan-ready Arrow batches
and a rebuilt ID → RowPointer map. Protobuf decoding produces Row objects
that must be appended to vectors. IPC decoding already yields vectors.
Every format rebuilds the index. The receiver is a test fixture using the
same batch and pointer classes as MiniDB. No durable writes are included.

| Live rows | Layout | Protobuf rows | Protobuf batches | Arrow IPC |
| ---: | --- | ---: | ---: | ---: |
| 1,024 | dense | 1.203 | 1.399 | 1.033 |
| 1,024 | fragmented | 1.024 | 1.453 | 1.866 |
| 10,000 | dense | 5.800 | 6.414 | 3.043 |
| 10,000 | fragmented | 6.012 | 5.351 | 5.196 |
| 100,000 | dense | 49.408 | 50.926 | 26.596 |
| 100,000 | fragmented | 48.262 | 50.335 | 42.207 |
| 1,000,000 | dense | 506.593 | 496.717 | 198.181 |
| 1,000,000 | fragmented | 475.233 | 483.526 | 357.433 |

For 10,000 live rows, phase times are in ms. Heap is cumulative JVM
allocation in decimal MB. Arrow is peak transfer allocator memory in decimal
MB, excluding source buffers. Neither measures process RSS. Independent
phase medians need not sum to the median total.

| Layout / format | Bytes | Encode | TCP | Decode | Build | Heap | Arrow |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Dense / rows | 369164 | 1.217 | 1.254 | 0.925 | 2.257 | 12.78 | 1.14 |
| Dense / batches | 379194 | 1.288 | 1.836 | 1.009 | 2.160 | 13.06 | 1.14 |
| Dense / IPC | 397704 | 0.509 | 1.290 | 0.383 | 0.821 | 5.99 | 0.62 |
| Fragmented / rows | 369164 | 1.167 | 1.659 | 0.604 | 1.990 | 12.78 | 1.14 |
| Fragmented / batches | 379223 | 0.878 | 1.655 | 0.646 | 2.100 | 13.16 | 1.14 |
| Fragmented / IPC | 401600 | 2.641 | 1.366 | 0.433 | 0.739 | 6.63 | 0.64 |

IPC had the largest payload here but saved receiver work. At 10,000 rows,
packing holes increased IPC encoding from 0.51 to 2.64 ms. Its fragmented
total was close to batched Protobuf. At 1,024 fragmented rows, individual
Protobuf rows were fastest. All twelve measured 10,000-row IPC transfers
finished below 7 ms, with a maximum of 5.76 ms. This cannot establish a
7 ms service guarantee.

### Method and limitations

One JVM, three warm-ups and six measured transfers per case, rotating format
order. The last warm-up checks every field and ID against the expected live
records after decoding. Tests also scan received batches after reader close
and cover fully deleted batches. The CSV records each trial separately.

This measures buffered local transfers with both endpoints in one JVM.
It includes array copies and scheduling. It excludes connection setup,
TLS, gRPC, Flight, RocksDB, concurrent writes and replica acknowledgments.
The fixture uses short, predictable strings and regular fragmentation.
The entire payload fits in memory. GC and JIT can affect short runs.

Before choosing a replication protocol, test bounded streaming between
separate hosts with realistic strings, irregular holes, backpressure and
durable writes. Snapshot consistency, sequencing and replay remain future
work. No replication RPC has been added.

## Limitations and practical workarounds

- **Memory and startup.** All batches remain in RAM. Budget for
  native buffers, vector growth, RocksDB memory, the Java ID map and results.
  The old 1,024-slot eviction and 8 KiB bypass are gone. Use small datasets,
  monitor heap and native memory, and leave headroom for startup and updates.
  The row cap does not bound bytes. Large strings can exhaust a vector.
- **Maintenance pauses.** A scheduled pass holds the store lock. Requests
  wait during copying and the worker waits for active scans. Reducing the
  batch cap can shorten pauses. It cannot guarantee a time or byte budget.
- **Temporary memory.** The worker inspects batch metadata, copies the full
  ID map and keeps old and new vectors until publication. Leave headroom.
  Fewer obsolete slots do not guarantee lower native allocation. Sparse
  writes below the threshold may leave old versions until restart.
- **Query cost.** For a nonzero page, Select scans all live IDs and sorts all
  matches in memory before applying the limit. A limit bounds response rows only. It evaluates one position at a time. A single store lock blocks other
  requests during the scan. Use selective predicates to reduce result size.
  They do not reduce the number of IDs visited. One unary response must fit
  in memory and within gRPC message limits.
- **Write failures.** The lock serializes access but cannot roll back a
  successful RocksDB write if Arrow fails. The store then rejects requests.
  Resolve memory pressure, reopen and check the ID before retrying. Default
  write options do not guarantee survival of a power failure.

## Future improvements

Possible compaction refinements include a byte budget, pause measurements,
and preparing immutable snapshots outside the lock. Concurrent copying
would require validating intervening writes and safely retiring old vectors.

5. **Batch statistics.** Track conservative column minima and maxima to skip
   batches that cannot satisfy a range predicate.
6. **Memory budget and eviction.** Track bytes, release cold batches and
   reload on demand. Account for the ID index as well as native buffers.
7. **Streaming.** Bound response memory with backpressure. Custom ordering
   needs a global merge or external sort before emitting ordered pages.

### Future Arrow batch-based query execution for larger-than-RAM tables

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
