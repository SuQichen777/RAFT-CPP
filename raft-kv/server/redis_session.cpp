#include <raft-kv/server/redis_session.h>
#include <raft-kv/common/log.h>
#include <unordered_map>
#include <raft-kv/server/redis_store.h>
#include <glib.h>

namespace kv {

#define RECEIVE_BUFFER_SIZE (1024 * 512)

namespace shared {

static const char* ok = "+OK\r\n";
static const char* err = "-ERR %s\r\n";
static const char* wrong_type = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
static const char* unknown_command = "-ERR unknown command `%s`\r\n";
static const char* wrong_number_arguments = "-ERR wrong number of arguments for '%s' command\r\n";
static const char* pong = "+PONG\r\n";
static const char* null = "$-1\r\n";

typedef std::function<void(RedisSessionPtr, struct redisReply* reply)> CommandCallback;

static std::unordered_map<std::string, CommandCallback> command_table = {
    {"ping", RedisSession::pingCommand},
    {"PING", RedisSession::pingCommand},
    {"get", RedisSession::getCommand},
    {"GET", RedisSession::getCommand},
    {"set", RedisSession::setCommand},
    {"SET", RedisSession::setCommand},
    {"del", RedisSession::delCommand},
    {"DEL", RedisSession::delCommand},
    {"keys", RedisSession::keysCommand},
    {"KEYS", RedisSession::keysCommand},
};

}

static void build_redis_string_array_reply(const std::vector<std::string>& strs, std::string& reply) {
  //*2\r\n$4\r\nkey1\r\n$4key2\r\n

  char buffer[64];
  snprintf(buffer, sizeof(buffer), "*%lu\r\n", strs.size());
  reply.append(buffer);

  for (const std::string& str : strs) {
    snprintf(buffer, sizeof(buffer), "$%lu\r\n", str.size());
    reply.append(buffer);

    if (!str.empty()) {
      reply.append(str);
      reply.append("\r\n");
    }
  }
}

RedisSession::RedisSession(StoreEngine* server, boost::asio::io_context& io_service)
    : quit_(false),
      server_(server),
      socket_(io_service),
      read_buffer_(RECEIVE_BUFFER_SIZE),
      reader_(redisReaderCreate()) {
}

void RedisSession::start() {
  if (quit_) {
    return;
  }
  auto self = shared_from_this();
  auto buffer = boost::asio::buffer(read_buffer_.data(), read_buffer_.size());
  auto handler = [self](const boost::system::error_code& error, size_t bytes) {
    if (bytes == 0) {
      return;
    }
    if (error) {
      LOG_DEBUG("read error %s", error.message().c_str());
      return;
    }

    self->handleRead(bytes);

  };
  socket_.async_read_some(buffer, std::move(handler));
}

void RedisSession::handleRead(size_t bytes) {
  uint8_t* start = read_buffer_.data();
  uint8_t* end = read_buffer_.data() + bytes;
  int err = REDIS_OK;
  std::vector<struct redisReply*> replies;

  while (!quit_ && start < end) {
    uint8_t* p = (uint8_t*) memchr(start, '\n', bytes);
    if (!p) {
      this->start();
      break;
    }

    size_t n = p + 1 - start;
    err = redisReaderFeed(reader_, (const char*) start, n);
    if (err != REDIS_OK) {
      LOG_DEBUG("redis protocol error %d, %s", err, reader_->errstr);
      quit_ = true;
      break;
    }

    struct redisReply* reply = NULL;
    err = redisReaderGetReply(reader_, (void**) &reply);
    if (err != REDIS_OK) {
      LOG_DEBUG("redis protocol error %d, %s", err, reader_->errstr);
      quit_ = true;
      break;
    }
    if (reply) {
      replies.push_back(reply);
    }

    start += n;
    bytes -= n;
  }
  if (err == REDIS_OK) {
    for (struct redisReply* reply : replies) {
      onRedisReply(reply);
    }
    this->start();
  }

  for (struct redisReply* reply : replies) {
    freeReplyObject(reply);
  }
}

void RedisSession::onRedisReply(struct redisReply* reply) {
  char buffer[256];
  if (reply->type != REDIS_REPLY_ARRAY) {
    LOG_WARN("wrong type %d", reply->type);
    sendReply(shared::wrong_type, strlen(shared::wrong_type));
    return;
  }

  if (reply->elements < 1) {
    LOG_WARN("wrong elements %lu", reply->elements);
    int n = snprintf(buffer, sizeof(buffer), shared::wrong_number_arguments, "");
    sendReply(buffer, n);
    return;
  }

  if (reply->element[0]->type != REDIS_REPLY_STRING) {
    LOG_WARN("wrong type %d", reply->element[0]->type);
    sendReply(shared::wrong_type, strlen(shared::wrong_type));
    return;
  }

  std::string command(reply->element[0]->str, reply->element[0]->len);
  auto it = shared::command_table.find(command);
  if (it == shared::command_table.end()) {
    int n = snprintf(buffer, sizeof(buffer), shared::unknown_command, command.c_str());
    sendReply(buffer, n);
    return;
  }
  shared::CommandCallback& cb = it->second;
  cb(shared_from_this(), reply);
}

void RedisSession::sendReply(const char* data, uint32_t len) {
  uint32_t bytes = send_buffer_.readable_bytes();
  send_buffer_.put((uint8_t*) data, len);
  if (bytes == 0) {
    startSend();
  }
}

void RedisSession::startSend() {
  if (!send_buffer_.readable()) {
    return;
  }
  auto self = shared_from_this();
  uint32_t remaining = send_buffer_.readable_bytes();
  auto buffer = boost::asio::buffer(send_buffer_.reader(), remaining);
  auto handler = [self](const boost::system::error_code& error, std::size_t bytes) {
    if (bytes == 0) {
      return;;
    }
    if (error) {
      LOG_DEBUG("send error %s", error.message().c_str());
      return;
    }
    std::string str((const char*) self->send_buffer_.reader(), bytes);
    self->send_buffer_.read_bytes(bytes);
    self->startSend();
  };
  boost::asio::async_write(socket_, buffer, std::move(handler));
}

void RedisSession::pingCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply) {
  self->sendReply(shared::pong, strlen(shared::pong));
}

void RedisSession::getCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply) {
  assert(reply->type = REDIS_REPLY_ARRAY);
  assert(reply->elements > 0);
  char buffer[256];

  if (reply->elements != 2) {
    LOG_WARN("wrong elements %lu", reply->elements);
    int n = snprintf(buffer, sizeof(buffer), shared::wrong_number_arguments, "get");
    self->sendReply(buffer, n);
    return;
  }

  if (reply->element[1]->type != REDIS_REPLY_STRING) {
    LOG_WARN("wrong type %d", reply->element[1]->type);
    self->sendReply(shared::wrong_type, strlen(shared::wrong_type));
    return;
  }

  std::string value;
  std::string key(reply->element[1]->str, reply->element[1]->len);
  bool get = self->server_->get(key, value);
  if (!get) {
    self->sendReply(shared::null, strlen(shared::null));
  } else {
    char* str = g_strdup_printf("$%lu\r\n%s\r\n", value.size(), value.c_str());
    self->sendReply(str, strlen(str));
    g_free(str);
  }
}

void RedisSession::setCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply) {
  assert(reply->type = REDIS_REPLY_ARRAY);
  assert(reply->elements > 0);
  char buffer[256];

  if (reply->elements != 3) {
    LOG_WARN("wrong elements %lu", reply->elements);
    int n = snprintf(buffer, sizeof(buffer), shared::wrong_number_arguments, "set");
    self->sendReply(buffer, n);
    return;
  }

  if (reply->element[1]->type != REDIS_REPLY_STRING || reply->element[2]->type != REDIS_REPLY_STRING) {
    LOG_WARN("wrong type %d", reply->element[1]->type);
    self->sendReply(shared::wrong_type, strlen(shared::wrong_type));
    return;
  }
  std::string key(reply->element[1]->str, reply->element[1]->len);
  std::string value(reply->element[2]->str, reply->element[2]->len);
  self->server_->set(std::move(key), std::move(value), [self](const Status& status) {
    if (status.is_ok()) {
      self->sendReply(shared::ok, strlen(shared::ok));
    } else {
      char buff[256];
      int n = snprintf(buff, sizeof(buff), shared::err, status.to_string().c_str());
      self->sendReply(buff, n);
    }
  });
}

void RedisSession::delCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply) {
  assert(reply->type = REDIS_REPLY_ARRAY);
  assert(reply->elements > 0);
  char buffer[256];

  if (reply->elements <= 1) { ;
    int n = snprintf(buffer, sizeof(buffer), shared::wrong_number_arguments, "del");
    self->sendReply(buffer, n);
    return;
  }

  std::vector<std::string> keys;
  for (size_t i = 1; i < reply->elements; ++i) {
    redisReply* element = reply->element[i];
    if (element->type != REDIS_REPLY_STRING) {
      self->sendReply(shared::wrong_type, strlen(shared::wrong_type));
      return;
    }

    keys.emplace_back(element->str, element->len);
  }

  self->server_->del(std::move(keys), [self](const Status& status) {
    if (status.is_ok()) {
      self->sendReply(shared::ok, strlen(shared::ok));
    } else {
      char buff[256];
      int n = snprintf(buff, sizeof(buff), shared::err, status.to_string().c_str());
      self->sendReply(buff, n);
    }
  });
}

void RedisSession::keysCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply) {
  assert(reply->type = REDIS_REPLY_ARRAY);
  assert(reply->elements > 0);
  char buffer[256];

  if (reply->elements != 2) { ;
    int n = snprintf(buffer, sizeof(buffer), shared::wrong_number_arguments, "keys");
    self->sendReply(buffer, n);
    return;
  }

  redisReply* element = reply->element[1];

  if (element->type != REDIS_REPLY_STRING) {
    self->sendReply(shared::wrong_type, strlen(shared::wrong_type));
    return;
  }

  std::vector<std::string> keys;
  self->server_->keys(element->str, element->len, keys);
  std::string str;
  build_redis_string_array_reply(keys, str);
  self->sendReply(str.data(), str.size());
}

}
