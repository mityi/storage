package lab;

import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.net.InetSocketAddress;

public final class Main extends TableGrpc.TableImplBase {
    private final Store store;

    private Main(Store store) { this.store = store; }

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

    static Server start(Store store, int port) throws Exception {
        return NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
                .addService(new Main(store)).build().start();
    }

    public static void main(String[] args) throws Exception {
        try (Store store = new Store("data")) {
            Server server = start(store, 50051);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                server.shutdown();
                try {
                    server.awaitTermination();
                } catch (InterruptedException interrupted) {
                    server.shutdownNow();
                }
                store.close();
            }));
            System.out.println("MiniDB listening on 127.0.0.1:50051");
            server.awaitTermination();
        }
    }
}
