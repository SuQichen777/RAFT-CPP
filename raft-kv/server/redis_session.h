#pragma once
#include <memory>
#include <boost/asio.hpp>
#include <hiredis/hiredis.h>
#include <raft-kv/common/bytebuffer.h>

namespace kv {

class StoreEngine;
class RedisSession : public std::enable_shared_from_this<RedisSession> {
 public:
  explicit RedisSession(StoreEngine* server, boost::asio::io_context& io_service);

  ~RedisSession() {
    redisReaderFree(reader_);
  }

  void start();

  void handleRead(size_t bytes);

  void onRedisReply(struct redisReply* reply);

  void sendReply(const char* data, uint32_t len);

  void startSend();

  static void pingCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply);

  static void getCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply);

  static void setCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply);

  static void delCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply);

  static void keysCommand(std::shared_ptr<RedisSession> self, struct redisReply* reply);
 public:
  bool quit_;
  StoreEngine* server_;
  boost::asio::ip::tcp::socket socket_;
  std::vector<uint8_t> read_buffer_;
  redisReader* reader_;
  ByteBuffer send_buffer_;
};
typedef std::shared_ptr<RedisSession> RedisSessionPtr;

}