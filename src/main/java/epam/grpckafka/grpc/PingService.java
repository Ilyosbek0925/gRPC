package epam.grpckafka.grpc;

import io.grpc.stub.StreamObserver;

public class PingService extends PingServiceGrpc.PingServiceImplBase {
    private static final String PONG_MESSAGE = "Pong";

    @Override
    public void ping(PingRequest request, StreamObserver<PingResponse> responseObserver) {
        responseObserver.onNext(PingResponse.newBuilder().setMessage(PONG_MESSAGE).build());
        responseObserver.onCompleted();
    }
}