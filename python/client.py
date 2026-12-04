import os
import sys

import grpc

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "target", "python"))
import ping_pb2
import ping_pb2_grpc

DEFAULT_HOST = "localhost"
DEFAULT_PORT = "8080"
DEFAULT_RPC_TIMEOUT_SECONDS = "5"
PING_MESSAGE = "Ping"


def main():
    host = os.getenv("GRPC_HOST", DEFAULT_HOST)
    port = os.getenv("GRPC_PORT", DEFAULT_PORT)
    address = sys.argv[1] if len(sys.argv) > 1 else f"{host}:{port}"
    timeout_seconds = int(os.getenv("GRPC_RPC_TIMEOUT_SECONDS", DEFAULT_RPC_TIMEOUT_SECONDS))
    with grpc.insecure_channel(address) as channel:
        response = ping_pb2_grpc.PingServiceStub(channel).Ping(
            ping_pb2.PingRequest(message=PING_MESSAGE), timeout=timeout_seconds
        )
        print(response.message)


if __name__ == "__main__":
    main()