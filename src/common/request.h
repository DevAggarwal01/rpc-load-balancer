#pragma once
#include "thumbnail.pb.h"
#include <grpcpp/support/status.h>

namespace rpc {
grpc::Status ValidateRequest(const thumbnail::v1::ThumbnailRequest& request);
std::string CacheKey(const thumbnail::v1::ThumbnailRequest& request);
std::string ManifestKey(const std::string& id, const std::string& version);
}  // namespace rpc

