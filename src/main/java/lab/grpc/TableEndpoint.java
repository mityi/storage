package lab.grpc;

import io.grpc.stub.StreamObserver;
import lab.*;
import lab.application.Store;
import static lab.grpc.Replies.send;

public final class TableEndpoint extends TableGrpc.TableImplBase {
    private final Store store;
    public TableEndpoint(Store store) { this.store = store; }

    @Override public void put(PutRequest request, StreamObserver<Row> reply) {
        send(reply, () -> {
            store.put(request.getTable(), request.getRow());
            return request.getRow();
        });
    }

    @Override public void get(RowKey key, StreamObserver<Row> reply) {
        send(reply, () -> store.get(key.getTable(), key.getId()));
    }

    @Override public void delete(RowKey key, StreamObserver<Row> reply) {
        send(reply, () -> store.delete(key.getTable(), key.getId()));
    }

    @Override public void update(UpdateRequest request, StreamObserver<Row> reply) {
        send(reply, () -> store.update(request));
    }

    @Override public void select(SelectRequest request, StreamObserver<SelectResult> reply) {
        send(reply, () -> store.select(request));
    }

    @Override public void meta(TableRequest request, StreamObserver<TableMeta> reply) {
        send(reply, () -> store.meta(request.getTable()));
    }
}
