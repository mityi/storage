package lab.grpc;

import io.grpc.stub.StreamObserver;
import lab.*;
import lab.application.Store;
import static lab.grpc.Replies.send;

public final class CatalogEndpoint extends CatalogGrpc.CatalogImplBase {
    private final Store store;
    public CatalogEndpoint(Store store) { this.store = store; }

    @Override public void createTable(CreateTableRequest request, StreamObserver<TableSchema> reply) {
        send(reply, () -> store.create(request));
    }

    @Override public void listTables(Empty request, StreamObserver<TableList> reply) {
        send(reply, store::list);
    }

    @Override public void describeTable(TableRequest request, StreamObserver<TableSchema> reply) {
        send(reply, () -> store.describe(request.getTable()));
    }

    @Override public void dropTable(TableRequest request, StreamObserver<Empty> reply) {
        send(reply, () -> {
            store.drop(request.getTable());
            return Empty.getDefaultInstance();
        });
    }
}
