package lab.storage;

import lab.*;
import static lab.Books.*;

import com.sun.management.ThreadMXBean;
import java.io.*;
import java.lang.management.ManagementFactory;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VarCharVector;

// Test-only snapshot receiver. Build the same point index and scan-ready
// Arrow batches for each codec, without a RocksDB write or server startup.
public class TransferBenchmark {
    private static final ThreadMXBean THREADS =
            (ThreadMXBean) ManagementFactory.getThreadMXBean();

    static Row book(int i) {
        return Books.book("book-" + i).putFields("name", text(i % 10 == 0 ? "Java 猫" : "Title " + i))
                .putFields("count", number(i - 10)).putFields("price", price((i * 73 % 10000) / 100.0)).putFields("active", flag(i % 3 != 0)).build();
    }

    static ArrowBatch writable(List<ArrowBatch> batches, BufferAllocator memory) {
        if (batches.isEmpty() || batches.getLast().isFull()) batches.add(new ArrowBatch(memory, ArrowSchemaFactory.create(SCHEMA)));
        return batches.getLast();
    }

    static void populate(List<ArrowBatch> source, BufferAllocator memory, int size, boolean fragmented) {
        for (int i = 0; i < size; i++) {
            var batch = writable(source, memory);
            var row = book(i);
            if (fragmented) batch.invalidate(batch.append(row.toBuilder().putFields("count", number(-999)).build()));
            batch.append(row);
        }
    }

    static Map<String, RowPointer> index(List<ArrowBatch> batches) {
        var positions = new HashMap<String, RowPointer>();
        for (int b = 0; b < batches.size(); b++) {
            var batch = batches.get(b);
            var ids = (VarCharVector) batch.vectors().getVector("id");
            for (int i = batch.nextLive(0); i >= 0; i = batch.nextLive(i + 1))
                positions.put(ids.getObject(i).toString(), new RowPointer(b, i));
        }
        return positions;
    }

    static void verify(List<ArrowBatch> batches, Map<String, RowPointer> index, int size) {
        if (index.size() != size || batches.stream().mapToInt(ArrowBatch::liveCount).sum() != size)
            throw new AssertionError("Wrong number of rows");
        for (int i = 0; i < size; i++) {
            var expected = book(i);
            var p = index.get(expected.getId());
            if (!expected.equals(batches.get(p.batchId()).read(p.rowIndex())))
                throw new AssertionError("Mismatch at " + i);
        }
    }

    private static void measure(TransferCodec codec, List<ArrowBatch> source, int size, boolean fragmented,
                                RootAllocator parent, int round, Socket sender, Socket receiver, ExecutorService io) throws Exception {
        try (var memory = parent.newChildAllocator("transfer", 0, Long.MAX_VALUE)) {
            var batches = new ArrayList<ArrowBatch>();
            try {
                long heap = THREADS.getTotalThreadAllocatedBytes();
                long start = System.nanoTime();
                byte[] payload = codec.encode(source, memory);
                long encoded = System.nanoTime();
                var future = io.submit(() -> receiver.getInputStream().readNBytes(payload.length));
                sender.getOutputStream().write(payload);
                byte[] bytes = future.get(30, TimeUnit.SECONDS);
                long received = System.nanoTime();
                var rows = codec.decode(bytes, memory, batches);
                long decoded = System.nanoTime();
                for (Row row : rows) writable(batches, memory).append(row);
                var index = index(batches);
                long ready = System.nanoTime();
                long allocated = THREADS.getTotalThreadAllocatedBytes() - heap;
                long peak = memory.getPeakMemoryAllocation();
                if (round == -1) verify(batches, index, size);
                if (round >= 0) System.out.printf(Locale.ROOT,
                        "%d,%s,%s,%d,%d,%.4f,%.4f,%.4f,%.4f,%.4f,%d,%d%n",
                        size, fragmented ? "fragmented" : "dense", codec, round, payload.length,
                        (encoded-start)/1e6, (received-encoded)/1e6, (decoded-received)/1e6,
                        (ready-decoded)/1e6, (ready-start)/1e6, allocated, peak);
            } finally {
                batches.forEach(ArrowBatch::close);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("live_rows,layout,format,round,bytes,encode_ms,tcp_ms,decode_ms,build_ms,ready_ms,heap_bytes,arrow_peak_bytes");
        var loopback = InetAddress.getLoopbackAddress();
        try (var listener = new ServerSocket(0, 1, loopback);
             var sender = new Socket(loopback, listener.getLocalPort());
             var receiver = listener.accept();
             var io = Executors.newSingleThreadExecutor()) {
            sender.setTcpNoDelay(true);
            receiver.setSoTimeout(30000);
            var codecs = TransferCodec.values();
            var sizes = args.length == 0 ? List.of(1024, 10000, 100000)
                    : java.util.Arrays.stream(args).map(Integer::parseInt).toList();
            for (int size : sizes) {
                for (boolean fragmented : List.of(false, true)) {
                    try (var memory = new RootAllocator()) {
                        var source = new ArrayList<ArrowBatch>();
                        try {
                            populate(source, memory, size, fragmented);
                            for (int round = -3; round < 6; round++)
                                for (int j = 0; j < codecs.length; j++)
                                    measure(codecs[(round+3+j)%3], source, size, fragmented,
                                            memory, round, sender, receiver, io);
                        } finally {
                            source.forEach(ArrowBatch::close);
                        }
                    }
                }
            }
        }
    }
}
