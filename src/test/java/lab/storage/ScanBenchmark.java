package lab.storage;

import lab.*;
import static lab.Books.*;

import com.sun.management.OperatingSystemMXBean;
import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
import java.util.*;

public class ScanBenchmark {
    private static final OperatingSystemMXBean OS =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private static final ThreadMXBean THREADS =
            (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private static volatile SelectResult sink;

    static SelectRequest priceAbove(double price) {
        return query().addWhere(Condition.newBuilder().setField("price").setType(Condition.Type.GT)
                .addValues(Value.newBuilder().setDecimal(price))).build();
    }

    static Map<String, SelectRequest> queries() {
        var queries = new LinkedHashMap<String, SelectRequest>();
        queries.put("all", query().build());
        queries.put("price50", priceAbove(50));
        queries.put("active", query().addWhere(Condition.newBuilder().setField("active")
                .addValues(Value.newBuilder().setFlag(true))).build());
        queries.put("name", query().addWhere(Condition.newBuilder().setField("name")
                .addValues(Value.newBuilder().setText("Java"))).build());
        queries.put("price99", priceAbove(99));
        queries.put("top10", query().addOrder(Order.newBuilder().setField("price"))
                .setLimit(Limit.newBuilder().setCount(10)).build());
        return queries;
    }

    static void populate(ArrowTable table, int size) {
        var random = new Random(42);
        for (int i = 0; i < size; i++) {
            table.put(book("book-" + i).putFields("count", number(i))
                    .putFields("name", text(i % 10 == 0 ? "Java" : "Title " + i))
                    .putFields("active", flag(random.nextBoolean())).putFields("price", price(random.nextDouble() * 100)).build());
        }
    }

    public static void main(String[] args) {
        System.err.println("Java " + Runtime.version() + ", processors " + Runtime.getRuntime().availableProcessors());
        System.out.println("size,query,mode,round,rows,ms,cpu_ms,heap_bytes");
        try (var seq = ExecutionMode.SEQUENTIAL.scanner();
             var virtual = ExecutionMode.VIRTUAL_THREADS.scanner();
             var fixed = ExecutionMode.FIXED_THREAD_POOL.scanner()) {
            var scanners = List.of(seq, virtual, fixed);
            var sizes = args.length == 0 ? List.of(10000, 100000)
                    : java.util.Arrays.stream(args).map(Integer::parseInt).toList();
            for (int size : sizes) {
                try (var table = new ArrowTable(SCHEMA)) {
                    populate(table, size);
                    for (var entry : queries().entrySet()) {
                        var query = entry.getValue();
                        var expected = table.select(query, seq);
                        for (var scanner : scanners)
                            if (!expected.equals(table.select(query, scanner)))
                                throw new AssertionError(entry.getKey());
                        expected = null;
                        int reps = Math.max(1, 100000 / size);
                        // Rotate who goes first, including during warm-up.
                        for (int round = 0; round < 12; round++) {
                            for (int j = 0; j < 3; j++) {
                                int index = (round + j) % 3;
                                var scanner = scanners.get(index);
                                long heap = THREADS.getTotalThreadAllocatedBytes();
                                long cpu = OS.getProcessCpuTime();
                                long start = System.nanoTime();
                                for (int r = 0; r < reps; r++) sink = table.select(query, scanner);
                                double ms = (System.nanoTime() - start) / 1e6 / reps;
                                double cpuMs = (OS.getProcessCpuTime() - cpu) / 1e6 / reps;
                                long bytes = (THREADS.getTotalThreadAllocatedBytes() - heap) / reps;
                                if (round >= 3) System.out.printf(Locale.ROOT,
                                        "%d,%s,%s,%d,%d,%.5f,%.5f,%d%n", size, entry.getKey(),
                                        ExecutionMode.values()[index], round - 2, sink.getRowsCount(), ms, cpuMs, bytes);
                                sink = null;
                            }
                        }
                    }
                }
            }
        }
    }
}
