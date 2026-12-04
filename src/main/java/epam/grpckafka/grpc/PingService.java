package epam.grpckafka.grpc;

import io.grpc.stub.StreamObserver;

public class PingService extends PingServiceGrpc.PingServiceImplBase {
    private static final String PONG_MESSAGE = "Pong";
    private static final String JSON_MESSAGE_FORMAT = "{%n  \"message\": \"%s\"%n}%n";

    @Override
    public void ping(PingRequest request, StreamObserver<PingResponse> responseObserver) {
        System.out.printf(JSON_MESSAGE_FORMAT, request.getMessage());
        responseObserver.onNext(PingResponse.newBuilder().setMessage(PONG_MESSAGE).build());
        responseObserver.onCompleted();
    }
}