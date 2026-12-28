package lab;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.net.InetSocketAddress;
import lab.application.CompactionSettings;
import lab.application.Store;
import lab.grpc.TableEndpoint;
import lab.storage.RocksArrowRepository;

public final class Main {
    public static Server start(Store store, int port) throws Exception {
        return NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
                .addService(new lab.grpc.CatalogEndpoint(store))
                .addService(new TableEndpoint(store)).build().start();
    }

    public static void main(String[] args) throws Exception {
        var config = CompactionSettings.from(System.getenv());
        try (Store store = new Store(new RocksArrowRepository(System.getenv().getOrDefault("MINIDB_DATA", "data-v2")), config)) {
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
