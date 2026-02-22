import sys
import os
from concurrent import futures

import grpc

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from proto import logging_pb2
from proto import logging_pb2_grpc

messages = {}


class LoggingServiceServicer(logging_pb2_grpc.LoggingServiceServicer):

    def LogMessage(self, request, context):
        uuid = request.uuid
        msg = request.msg

        if uuid in messages:
            print(f"[DEDUP] Message with UUID={uuid} already exists, skipping.")
            return logging_pb2.LogResponse(status="duplicate, ignored")

        messages[uuid] = msg
        print(f"[LOG] Stored message: UUID={uuid}, msg='{msg}'")
        return logging_pb2.LogResponse(status="ok")

    def GetLogs(self, request, context):
        all_messages = list(messages.values())
        print(f"[LOG] Returning {len(all_messages)} messages")
        return logging_pb2.GetLogsResponse(messages=all_messages)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    logging_pb2_grpc.add_LoggingServiceServicer_to_server(
        LoggingServiceServicer(), server
    )
    server.add_insecure_port("[::]:50051")
    print("=== Logging Service (gRPC) starting on port 50051 ===")
    server.start()
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
