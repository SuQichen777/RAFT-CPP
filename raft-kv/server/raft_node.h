#pragma once
#include <string>
#include <stdint.h>
#include <memory>
#include <vector>
#include <raft-kv/transport/transport.h>
#include <raft-kv/raft/node.h>
#include <raft-kv/server/redis_store.h>
#include <raft-kv/wal/wal.h>
#include <raft-kv/snap/snapshotter.h>

namespace kv {

class StorageNode : public StorageServer {
 public:
  static void main(uint64_t id, const std::string& cluster, uint16_t port);

  explicit StorageNode(uint64_t id, const std::string& cluster, uint16_t port);

  ~StorageNode() final;

  void stop();

  void propose(std::shared_ptr<std::vector<uint8_t>> data, const StatusCallback& callback);

  void process(proto::MessagePtr msg, const StatusCallback& callback) final;

  void isIdRemoved(uint64_t id, const std::function<void(bool)>& callback) final;

  void reportUnreachable(uint64_t id) final;

  void reportSnapshot(uint64_t id, SnapshotStatus status) final;

  uint64_t nodeId() const final { return id_; }

  bool publishEntries(const std::vector<proto::EntryPtr>& entries);
  void entriesToApply(const std::vector<proto::EntryPtr>& entries, std::vector<proto::EntryPtr>& ents);
  void maybeTriggerSnapshot();

 private:
  void startTimer();
  void pullReadyEvents();
  Status saveSnapshot(const proto::Snapshot& snap);
  void publishSnapshot(const proto::Snapshot& snap);

  // replay_WAL replays WAL entries into the raft instance.
  void replay_WAL();
  // open_WAL opens a WAL ready for reading.
  void openWAL(const proto::Snapshot& snap);

  void schedule();

  uint16_t port_;
  pthread_t pthread_id_;
  boost::asio::io_context io_service_;
  boost::asio::deadline_timer timer_;
  uint64_t id_;
  std::vector<std::string> peers_;
  uint64_t last_index_;
  proto::ConfStatePtr conf_state_;
  uint64_t snapshot_index_;
  uint64_t applied_index_;

  MemoryStoragePtr storage_;
  std::unique_ptr<Node> node_;
  TransporterPtr transport_;
  std::shared_ptr<StoreEngine> redis_server_;

  std::vector<uint8_t> snap_data_;
  std::string snap_dir_;
  uint64_t snap_count_;
  std::unique_ptr<SnapshotManager> snapshotter_;

  std::string wal_dir_;
  WAL_ptr wal_;
};
typedef std::shared_ptr<StorageNode> StorageNodePtr;

}