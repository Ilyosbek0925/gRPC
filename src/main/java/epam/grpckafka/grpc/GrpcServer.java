package epam.grpckafka.grpc;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class GrpcServer implements SmartLifecycle {
    private final int port;
    private Server server;

    public GrpcServer(@Value("${grpc.port}") int port) {
        this.port = port;
    }

    @Override
    public void start() {
        try {
            server = ServerBuilder.forPort(port).addService(new PingService()).build().start();
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to start gRPC server on port " + port, exception);
        }
    }

    @Override
    public void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    @Override
    public boolean isRunning() {
        return server != null && !server.isShutdown();
    }

    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }
}