#pragma once
#include <raft-kv/raft/proto.h>

namespace kv {

// Unstable.entries[i] has raft log position i+unstable.offset.
// Note that unstable.offset may be less than the highest log
// position in storage; this means that the next write to storage
// might need to truncate the log before persisting unstable.entries.
class Unstable {
 public:
  explicit Unstable(uint64_t offset)
      : offset_(offset) {

  }

  // maybe_first_index returns the index of the first possible entry in entries
  // if it has a snapshot.
  void maybeFirstIndex(uint64_t& index, bool& ok);

  // maybe_last_index returns the last index if it has at least one
  // unstable entry or snapshot.
  void maybeLastIndex(uint64_t& index, bool& ok);

  // maybe_term returns the term of the entry at index i, if there
  // is any.
  void maybeTerm(uint64_t index, uint64_t& term, bool& ok);

  void stableTo(uint64_t index, uint64_t term);

  void stableSnapTo(uint64_t index);

  void restore(proto::SnapshotPtr snapshot);

  void truncateAndAppend(std::vector<proto::EntryPtr> entries);

  void slice(uint64_t low, uint64_t high, std::vector<proto::EntryPtr>& entries);
 public:
  // the incoming unstable snapshot, if any.
  proto::SnapshotPtr snapshot_;
  // all entries that have not yet been written to storage.

  std::vector<proto::EntryPtr> entries_;
  uint64_t offset_;
};
typedef std::shared_ptr<Unstable> UnstablePtr;

}
