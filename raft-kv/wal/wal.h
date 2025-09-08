#pragma once
#include <raft-kv/raft/proto.h>
#include <memory>
#include <raft-kv/common/status.h>
#include <stdio.h>

namespace kv {

struct WAL_Snapshot {
  uint64_t index;
  uint64_t term;
  MSGPACK_DEFINE (index, term);
};

typedef uint8_t WAL_type;

#pragma pack(1)
struct WAL_Record {
  WAL_type type;  /*the data type*/
  uint8_t len[3]; /*the data length, max len: 0x00FFFFFF*/
  uint32_t crc;   /*crc32 for data*/
  char data[0];
};
#pragma pack()

#define MAX_WAL_RECORD_LEN (0x00FFFFFF)

static inline uint32_t WAL_Record_len(const WAL_Record& record) {
  return uint32_t(record.len[2]) << 16 | uint32_t(record.len[1]) << 8 | uint32_t(record.len[0]) << 0;
}

static inline void set_WAL_Record_len(WAL_Record& record, uint32_t len) {
  len = std::min(len, (uint32_t) MAX_WAL_RECORD_LEN);
  record.len[2] = (len >> 16) & 0x000000FF;
  record.len[1] = (len >> 8) & 0x000000FF;
  record.len[0] = (len >> 0) & 0x000000FF;
}

class WAL_File;

class WriteAheadLog;
typedef std::shared_ptr<WriteAheadLog> WAL_ptr;
class WriteAheadLog {
 public:
  static void create(const std::string& dir);

  static WAL_ptr open(const std::string& dir, const WAL_Snapshot& snap);

  ~WriteAheadLog() = default;

  //After read_all, the WAL will be ready for appending new records.
  Status readAll(proto::HardState& hs, std::vector<proto::EntryPtr>& ents);

  Status save(proto::HardState hs, const std::vector<proto::EntryPtr>& ents);

  Status saveSnapshot(const WAL_Snapshot& snap);

  Status saveEntry(const proto::Entry& entry);

  Status saveHardState(const proto::HardState& hs);

  Status cut();

  // release_to releases the wal file, which has smaller index than the given index
  // except the largest one among them.
  // For example, if WAL is holding lock 1,2,3,4,5,6, releaseTo(4) will release
  // lock 1,2 but keep 3. releaseTo(5) will release 1,2,3 but keep 4.
  Status releaseTo(uint64_t index);

  void getWalNames(const std::string& dir, std::vector<std::string>& names);

  static bool parseWalName(const std::string& name, uint64_t* seq, uint64_t* index);

  // names should have been sorted based on sequence number.
  // is_valid_seq checks whether seq increases continuously.
  static bool isValidSeq(const std::vector<std::string>& names);

  static bool searchIndex(const std::vector<std::string>& names, uint64_t index, uint64_t* name_index);

 private:
  explicit WriteAheadLog(const std::string& dir)
      : dir_(dir),
      enti_(0) {
    memset(&start_, 0, sizeof(start_));
  }

  void handleRecordWalRecord(WAL_type type,
                                const char* data,
                                size_t data_len,
                                bool& matchsnap,
                                proto::HardState& hs,
                                std::vector<proto::EntryPtr>& ents);

  std::string dir_;
  proto::HardState state_;  // hardstate recorded at the head of WAL
  WAL_Snapshot start_;      // snapshot to start reading
  uint64_t enti_;            // index of the last entry saved to the wal
  std::vector<std::shared_ptr<WAL_File>> files_;

};

}
