package lab.storage;

import java.util.concurrent.Executors;

// Forced modes belong to the comparison harness only.
enum ExecutionMode {
    SEQUENTIAL, VIRTUAL_THREADS, FIXED_THREAD_POOL;

    BatchScanner scanner() {
        return switch (this) {
            case SEQUENTIAL -> new BatchScanner(null, 0);
            case VIRTUAL_THREADS -> new BatchScanner(Executors.newVirtualThreadPerTaskExecutor(), 1);
            case FIXED_THREAD_POOL -> new BatchScanner(
                    Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors()), 1);
        };
    }
}
