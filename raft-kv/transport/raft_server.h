#pragma once
#include <memory>
#include <raft-kv/raft/proto.h>
#include <raft-kv/raft/node.h>
#include <raft-kv/common/status.h>

namespace kv {

class StorageServer {
 public:
  virtual ~StorageServer() = default;

  virtual void process(proto::MessagePtr msg, const std::function<void(const Status&)>& callback) = 0;

  virtual void isIdRemoved(uint64_t id, const std::function<void(bool)>& callback) = 0;

  virtual void reportUnreachable(uint64_t id) = 0;

  virtual void reportSnapshot(uint64_t id, SnapshotStatus status) = 0;

  virtual uint64_t nodeId() const = 0;
};
typedef std::shared_ptr<StorageServer> StorageServerPtr;

class IoServer {
 public:
  virtual void start() = 0;
  virtual void stop() = 0;

  static std::shared_ptr<IoServer> create(void* io_service,
                                          const std::string& host,
                                          StorageServer* raft);
};
typedef std::shared_ptr<IoServer> IoServerPtr;

}