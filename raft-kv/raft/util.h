#pragma once
#include <raft-kv/raft/proto.h>

namespace kv {

void entryLimitSize(uint64_t max_size, std::vector<proto::EntryPtr>& entries);

// vote_resp_msg_type maps vote and prevote message types to their corresponding responses.
proto::MessageType vote_resp_msg_type(proto::MessageType type);

bool isLocalMsg(proto::MessageType type);

uint32_t computeCrc32(const char* data, size_t len);

bool isMustSync(const proto::HardState& st, const proto::HardState& prevst, size_t entsnum);

}
