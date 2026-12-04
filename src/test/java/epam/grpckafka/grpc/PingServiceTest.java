package epam.grpckafka.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PingServiceTest {
    @Test
    void respondsToPing() throws Exception {
        PrintStream originalOutput = System.out;
        ByteArrayOutputStream serverOutput = new ByteArrayOutputStream();
        System.setOut(new PrintStream(serverOutput, true, StandardCharsets.UTF_8));
        Server server = ServerBuilder.forPort(0).addService(new PingService()).build().start();
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", server.getPort())
                .usePlaintext().build();
        try {
            PingResponse response = PingServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(5, TimeUnit.SECONDS)
                    .ping(PingRequest.newBuilder().setMessage("Ping").build());
            assertEquals("Pong", response.getMessage());
            assertEquals("{%n  \"message\": \"Ping\"%n}%n".formatted(System.lineSeparator(), System.lineSeparator(), System.lineSeparator()),
                    serverOutput.toString(StandardCharsets.UTF_8));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            System.setOut(originalOutput);
        }
    }
}