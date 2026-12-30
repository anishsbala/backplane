#include "backplane.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <iostream>

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  auto stub = backplane::BackplaneService::NewStub(
      grpc::CreateChannel(argv[1], grpc::InsecureChannelCredentials()));
  auto deadline = std::chrono::system_clock::now() + std::chrono::seconds(3);
  grpc::ClientContext old, current;
  old.set_deadline(deadline);
  current.set_deadline(deadline);
  backplane::LeaseTaskRequest lease;
  backplane::LeaseTaskReply grant;
  lease.set_worker_id("legacy");
  if (stub->LeaseTask(&old, lease, &grant).error_code() != grpc::StatusCode::FAILED_PRECONDITION)
    return 1;
  lease.set_protocol_version(2);
  if (!stub->LeaseTask(&current, lease, &grant).ok() || !grant.found() ||
      grant.task().generation() != 1) return 1;

  auto rejected = [&](auto request, auto invoke, auto response) {
    grpc::ClientContext context;
    context.set_deadline(deadline);
    request.set_task_id(grant.task().id());
    request.set_worker_id("legacy");
    auto status = ((*stub).*invoke)(&context, request, &response);
    return status.error_code() == grpc::StatusCode::FAILED_PRECONDITION;
  };
  using Stub = backplane::BackplaneService::Stub;
  backplane::BasicReply basic;
  if (!rejected(backplane::HeartbeatRequest{}, &Stub::Heartbeat, basic) ||
      !rejected(backplane::CheckpointRequest{}, &Stub::Checkpoint, basic) ||
      !rejected(backplane::MaybePreemptRequest{}, &Stub::MaybePreempt, backplane::MaybePreemptReply{}) ||
      !rejected(backplane::CompleteTaskRequest{}, &Stub::CompleteTask, basic)) return 1;
  std::cout << "unfenced mutations rejected\n";
}
