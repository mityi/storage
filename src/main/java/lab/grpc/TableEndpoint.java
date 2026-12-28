package lab.grpc;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lab.Key;
import lab.MetaRequest;
import lab.Row;
import lab.SelectResult;
import lab.SelectRow;
import lab.TableGrpc;
import lab.TableMeta;
import lab.UpdateRow;
import lab.application.Store;

public final class TableEndpoint extends TableGrpc.TableImplBase {
    private final Store store;

    public TableEndpoint(Store store) { this.store = store; }

    @Override
    public void meta(MetaRequest request, StreamObserver<TableMeta> reply) {
        try {
            reply.onNext(store.meta());
            reply.onCompleted();
        } catch (Exception error) {
            fail(reply, error);
        }
    }

    @Override
    public void put(Row row, StreamObserver<Row> reply) {
        try {
            store.put(row);
            reply.onNext(row);
            reply.onCompleted();
        } catch (Exception error) {
            fail(reply, error);
        }
    }

    @Override
    public void get(Key key, StreamObserver<Row> reply) {
        try {
            sendRow(reply, store.get(key.getId()));
        } catch (Exception error) {
            fail(reply, error);
        }
    }

    @Override
    public void update(UpdateRow patch, StreamObserver<Row> reply) {
        try {
            sendRow(reply, store.update(patch));
        } catch (Exception error) {
            fail(reply, error);
        }
    }

    @Override
    public void delete(Key key, StreamObserver<Row> reply) {
        try {
            sendRow(reply, store.delete(key.getId()));
        } catch (Exception error) {
            fail(reply, error);
        }
    }

    private void sendRow(StreamObserver<Row> reply, Row row) {
        if (row == null) {
            reply.onError(Status.NOT_FOUND.asRuntimeException());
            return;
        }
        reply.onNext(row);
        reply.onCompleted();
    }

    @Override
    public void select(SelectRow query, StreamObserver<SelectResult> reply) {
        try {
            reply.onNext(store.select(query));
            reply.onCompleted();
        } catch (Exception error) {
            fail(reply, error);
        }
    }

    private void fail(StreamObserver<?> reply, Exception error) {
        if (error instanceof IllegalArgumentException) {
            reply.onError(Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException());
        } else {
            error.printStackTrace();
            reply.onError(Status.INTERNAL.asRuntimeException());
        }
    }
}
