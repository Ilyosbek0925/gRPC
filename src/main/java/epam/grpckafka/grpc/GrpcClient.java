package epam.grpckafka.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.concurrent.TimeUnit;

public class GrpcClient {
    private static final String DEFAULT_HOST = "localhost";
    private static final String DEFAULT_PORT = "8080";
    private static final String DEFAULT_RPC_TIMEOUT_SECONDS = "5";
    private static final long CHANNEL_SHUTDOWN_TIMEOUT_SECONDS = 5;
    private static final String PING_MESSAGE = "Ping";
    private static final String JSON_MESSAGE_FORMAT = "{%n  \"message\": \"%s\"%n}%n";

    public static void main(String[] args) throws InterruptedException {
        String host = args.length > 0 ? args[0] : System.getenv().getOrDefault("GRPC_HOST", DEFAULT_HOST);
        int port = Integer.parseInt(args.length > 1 ? args[1] : System.getenv().getOrDefault("GRPC_PORT", DEFAULT_PORT));
        long rpcTimeoutSeconds = Long.parseLong(System.getenv().getOrDefault("GRPC_RPC_TIMEOUT_SECONDS", DEFAULT_RPC_TIMEOUT_SECONDS));
        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        try {
            System.out.printf(JSON_MESSAGE_FORMAT, sendPing(channel, rpcTimeoutSeconds).getMessage());
        } finally {
            channel.shutdownNow().awaitTermination(CHANNEL_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    private static PingResponse sendPing(ManagedChannel channel, long rpcTimeoutSeconds) {
        return PingServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(rpcTimeoutSeconds, TimeUnit.SECONDS)
                .ping(PingRequest.newBuilder().setMessage(PING_MESSAGE).build());
    }
}