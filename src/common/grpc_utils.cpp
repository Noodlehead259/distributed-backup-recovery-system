#include "common/grpc_utils.h"

namespace dbrs {

grpc::Status ToGrpcStatus(const Status& status) {
    if (status.ok()) {
        return grpc::Status::OK;
    }
    switch (status.code()) {
        case StatusCode::kOk:
            return grpc::Status::OK;
        case StatusCode::kInvalidArgument:
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, status.message());
        case StatusCode::kNotFound:
            return grpc::Status(grpc::StatusCode::NOT_FOUND, status.message());
        case StatusCode::kAlreadyExists:
            return grpc::Status(grpc::StatusCode::ALREADY_EXISTS, status.message());
        case StatusCode::kFailedPrecondition:
            return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, status.message());
        case StatusCode::kUnavailable:
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, status.message());
        case StatusCode::kDataLoss:
            return grpc::Status(grpc::StatusCode::DATA_LOSS, status.message());
        case StatusCode::kInternal:
            return grpc::Status(grpc::StatusCode::INTERNAL, status.message());
    }
    return grpc::Status(grpc::StatusCode::UNKNOWN, status.message());
}

Status FromGrpcStatus(const grpc::Status& status) {
    if (status.ok()) {
        return Status::Ok();
    }
    switch (status.error_code()) {
        case grpc::StatusCode::INVALID_ARGUMENT:
            return Status::InvalidArgument(status.error_message());
        case grpc::StatusCode::NOT_FOUND:
            return Status::NotFound(status.error_message());
        case grpc::StatusCode::ALREADY_EXISTS:
            return Status::AlreadyExists(status.error_message());
        case grpc::StatusCode::FAILED_PRECONDITION:
            return Status::FailedPrecondition(status.error_message());
        case grpc::StatusCode::UNAVAILABLE:
        case grpc::StatusCode::DEADLINE_EXCEEDED:
            return Status::Unavailable(status.error_message());
        case grpc::StatusCode::DATA_LOSS:
            return Status::DataLoss(status.error_message());
        default:
            return Status::Internal(status.error_message());
    }
}

grpc::ChannelArguments MakeDefaultChannelArguments() {
    grpc::ChannelArguments args;
    args.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
    args.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
    return args;
}

std::shared_ptr<grpc::Channel> CreateGrpcChannel(const std::string& target) {
    return grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(),
                                     MakeDefaultChannelArguments());
}

}  // namespace dbrs
