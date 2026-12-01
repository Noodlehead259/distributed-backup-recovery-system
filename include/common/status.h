#pragma once

#include <string>
#include <utility>
#include <variant>

namespace dbrs {

enum class StatusCode {
    kOk = 0,
    kInvalidArgument,
    kNotFound,
    kAlreadyExists,
    kFailedPrecondition,
    kUnavailable,
    kDataLoss,
    kInternal,
};

class Status {
public:
    Status() = default;
    Status(StatusCode code, std::string message)
        : code_(code), message_(std::move(message)) {}

    static Status Ok() { return Status(); }
    static Status InvalidArgument(std::string msg) {
        return Status(StatusCode::kInvalidArgument, std::move(msg));
    }
    static Status NotFound(std::string msg) {
        return Status(StatusCode::kNotFound, std::move(msg));
    }
    static Status AlreadyExists(std::string msg) {
        return Status(StatusCode::kAlreadyExists, std::move(msg));
    }
    static Status FailedPrecondition(std::string msg) {
        return Status(StatusCode::kFailedPrecondition, std::move(msg));
    }
    static Status Unavailable(std::string msg) {
        return Status(StatusCode::kUnavailable, std::move(msg));
    }
    static Status DataLoss(std::string msg) {
        return Status(StatusCode::kDataLoss, std::move(msg));
    }
    static Status Internal(std::string msg) {
        return Status(StatusCode::kInternal, std::move(msg));
    }

    bool ok() const { return code_ == StatusCode::kOk; }
    StatusCode code() const { return code_; }
    const std::string& message() const { return message_; }

    std::string ToString() const {
        if (ok()) {
            return "OK";
        }
        return std::string(CodeName(code_)) + ": " + message_;
    }

    static const char* CodeName(StatusCode code) {
        switch (code) {
            case StatusCode::kOk: return "OK";
            case StatusCode::kInvalidArgument: return "INVALID_ARGUMENT";
            case StatusCode::kNotFound: return "NOT_FOUND";
            case StatusCode::kAlreadyExists: return "ALREADY_EXISTS";
            case StatusCode::kFailedPrecondition: return "FAILED_PRECONDITION";
            case StatusCode::kUnavailable: return "UNAVAILABLE";
            case StatusCode::kDataLoss: return "DATA_LOSS";
            case StatusCode::kInternal: return "INTERNAL";
        }
        return "UNKNOWN";
    }

private:
    StatusCode code_ = StatusCode::kOk;
    std::string message_;
};

template <typename T>
class StatusOr {
public:
    StatusOr(const Status& status) : state_(status) {}
    StatusOr(Status&& status) : state_(std::move(status)) {}
    StatusOr(const T& value) : state_(value) {}
    StatusOr(T&& value) : state_(std::move(value)) {}

    bool ok() const { return std::holds_alternative<T>(state_); }

    const Status& status() const {
        static const Status kOkStatus = Status::Ok();
        return ok() ? kOkStatus : std::get<Status>(state_);
    }

    const T& value() const& { return std::get<T>(state_); }
    T& value() & { return std::get<T>(state_); }
    T&& value() && { return std::get<T>(std::move(state_)); }

private:
    std::variant<Status, T> state_;
};

}  // namespace dbrs
