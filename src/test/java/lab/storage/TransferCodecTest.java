package lab.storage;

import lab.*;
import static lab.Books.*;

import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.junit.Test;
import static org.junit.Assert.*;

public class TransferCodecTest {
    @Test public void allFormatsPreserveLiveValuesAcrossBatchBoundaries() throws Exception {
        for (boolean fragmented : List.of(false, true)) roundTrip(2051, fragmented);
    }

    @Test public void fullyDeletedBatchProducesNoRows() throws Exception {
        roundTrip(0, true);
    }

    private void roundTrip(int size, boolean fragmented) throws Exception {
        try (var memory = new RootAllocator()) {
            var source = new ArrayList<ArrowBatch>();
            try {
                TransferBenchmark.populate(source, memory, size, fragmented);
                var dead = new ArrowBatch(memory, ArrowSchemaFactory.create(SCHEMA));
                source.add(dead);
                dead.invalidate(dead.append(TransferBenchmark.book(42)));
                for (var codec : TransferCodec.values()) {
                    try (var transfer = memory.newChildAllocator("transfer", 0, Long.MAX_VALUE)) {
                        var received = new ArrayList<ArrowBatch>();
                        try {
                            var bytes = codec.encode(source, transfer);
                            var rows = codec.decode(bytes, transfer, received);
                            for (var row : rows) {
                                if (received.isEmpty() || received.getLast().isFull())
                                    received.add(new ArrowBatch(transfer, ArrowSchemaFactory.create(SCHEMA)));
                                received.getLast().append(row);
                            }
                            TransferBenchmark.verify(received, TransferBenchmark.index(received), size);
                            try (var scanner = new BatchScanner()) {
                                var result = scanner.scan(received, (batch, i) -> batch.read(i).getFieldsOrThrow("active").getFlag());
                                assertEquals(size - (size + 2) / 3, result.size());
                            }
                        } finally {
                            received.forEach(ArrowBatch::close);
                        }
                    }
                }
            } finally {
                source.forEach(ArrowBatch::close);
            }
        }
    }
}
