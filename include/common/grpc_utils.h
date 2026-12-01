#pragma once

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <cstdint>
#include <memory>

#include "common/config.h"
#include "common/status.h"

namespace dbrs {

grpc::Status ToGrpcStatus(const Status& status);
Status FromGrpcStatus(const grpc::Status& status);

grpc::ChannelArguments MakeDefaultChannelArguments();
std::shared_ptr<grpc::Channel> CreateGrpcChannel(const std::string& target);

inline void ApplyDeadline(grpc::ClientContext& context, uint32_t timeout_ms) {
    if (timeout_ms > 0) {
        context.set_deadline(std::chrono::system_clock::now() +
                             std::chrono::milliseconds(timeout_ms));
    }
}

}  // namespace dbrs
