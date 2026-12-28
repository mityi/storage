package lab.storage;

import lab.*;
import static lab.Books.*;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.ExtensionRegistryLite;
import java.io.*;
import java.util.List;
import java.util.ArrayList;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;

// All three formats start with MiniDB batches and deliver just the live rows.
enum TransferCodec {
    PROTO_ROWS, PROTO_BATCHES, ARROW_IPC;

    byte[] encode(List<ArrowBatch> source, BufferAllocator memory) throws IOException {
        var out = new ByteArrayOutputStream();
        if (this == ARROW_IPC) {
            writeArrow(source, memory, out);
        } else {
            var coded = CodedOutputStream.newInstance(out);
            for (var batch : source) {
                var group = SelectResult.newBuilder();
                for (int i = batch.nextLive(0); i >= 0; i = batch.nextLive(i + 1)) {
                    Row row = batch.read(i);
                    if (this == PROTO_ROWS) coded.writeMessageNoTag(row);
                    else group.addRows(row);
                }
                if (group.getRowsCount() > 0) coded.writeMessageNoTag(group.build());
            }
            coded.flush();
        }
        return out.toByteArray();
    }

    private static void writeArrow(List<ArrowBatch> source, BufferAllocator memory,
                                   OutputStream out) throws IOException {
        // A writer binds to one root. Load dense buffers by reference and copy
        // only live positions when the source bitmap has holes.
        try (var staging = new ArrowBatch(memory, ArrowSchemaFactory.create(SCHEMA));
             var writer = new ArrowStreamWriter(staging.vectors(), null, out)) {
            var target = staging.vectors();
            var loader = new VectorLoader(target);
            writer.start();
            for (var batch : source) {
                if (batch.liveCount() == 0) continue;
                target.clear();
                var input = batch.vectors();
                if (batch.liveCount() == batch.physicalCount()) {
                    try (var record = new VectorUnloader(input).getRecordBatch()) {
                        loader.load(record);
                    }
                } else {
                    int dest = 0;
                    for (int i = batch.nextLive(0); i >= 0; i = batch.nextLive(i + 1)) {
                        for (var column : input.getFieldVectors())
                            target.getVector(column.getName()).copyFromSafe(i, dest, column);
                        dest++;
                    }
                    target.setRowCount(dest);
                }
                writer.writeBatch();
            }
            writer.end();
        }
    }

    List<Row> decode(byte[] bytes, BufferAllocator memory, List<ArrowBatch> batches) throws IOException {
        var in = new ByteArrayInputStream(bytes);
        var rows = new ArrayList<Row>();
        switch (this) {
            case PROTO_ROWS, PROTO_BATCHES -> {
                var coded = CodedInputStream.newInstance(bytes);
                var registry = ExtensionRegistryLite.getEmptyRegistry();
                while (!coded.isAtEnd()) {
                    if (this == PROTO_ROWS) rows.add(coded.readMessage(Row.parser(), registry));
                    else rows.addAll(coded.readMessage(SelectResult.parser(), registry).getRowsList());
                }
            }
            case ARROW_IPC -> {
                try (var reader = new ArrowStreamReader(in, memory)) {
                    while (reader.loadNextBatch()) {
                        var batch = new ArrowBatch(memory, ArrowSchemaFactory.create(SCHEMA));
                        batches.add(batch);
                        batch.loadDense(reader.getVectorSchemaRoot());
                    }
                }
            }
        }
        return rows;
    }
}
