#pragma once
#include <string>
#include <memory>
#include <raft-kv/raft/proto.h>
#include <raft-kv/common/status.h>

namespace kv {

class SnapshotManager {
 public:
  explicit SnapshotManager(const std::string& dir)
      : dir_(dir) {
  }

  ~SnapshotManager() = default;

  Status loadSnapshot(proto::Snapshot& snapshot);

  Status saveSnapshot(const proto::Snapshot& snapshot);

  static std::string snapshotName(uint64_t term, uint64_t index);

 private:
  void getSnapshotNames(std::vector<std::string>& names);

  Status loadSnapshot(const std::string& filename, proto::Snapshot& snapshot);

 private:
  std::string dir_;
};

}