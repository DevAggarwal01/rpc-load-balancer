#include "common/request.h"
#include <cstdint>

namespace rpc {
namespace {
void Field(std::string& key, const std::string& value) {
  const auto size = static_cast<std::uint32_t>(value.size());
  for (int shift = 24; shift >= 0; shift -= 8) key.push_back(static_cast<char>((size >> shift) & 255));
  key += value;
}
bool Identifier(const std::string& value) {
  if (value.empty() || value.size() > 128) return false;
  for (unsigned char ch : value)
    if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
          (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' || ch == '.')) return false;
  return value != "." && value != "..";
}
}
grpc::Status ValidateRequest(const thumbnail::v1::ThumbnailRequest& r) {
  if (!Identifier(r.image_id()) || !Identifier(r.image_version()))
    return {grpc::StatusCode::INVALID_ARGUMENT, "invalid image ID or version"};
  if (!r.width() || !r.height() || r.width() > 1024 || r.height() > 1024)
    return {grpc::StatusCode::INVALID_ARGUMENT, "dimensions must be 1..1024"};
  if (r.output_format() != thumbnail::v1::JPEG && r.output_format() != thumbnail::v1::PNG)
    return {grpc::StatusCode::INVALID_ARGUMENT, "format must be JPEG or PNG"};
  return grpc::Status::OK;
}
std::string ManifestKey(const std::string& id, const std::string& version) {
  std::string key;
  Field(key, id); Field(key, version);
  return key;
}
std::string CacheKey(const thumbnail::v1::ThumbnailRequest& r) {
  auto key = ManifestKey(r.image_id(), r.image_version());
  Field(key, std::to_string(r.width())); Field(key, std::to_string(r.height()));
  Field(key, std::to_string(r.output_format())); Field(key, "pipeline-v1-area-jpeg85-png3");
  return key;
}
}  // namespace rpc

