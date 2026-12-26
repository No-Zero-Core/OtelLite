#pragma once

// Readiness notification: kqueue on macOS/BSD, epoll on Linux. Level-triggered.

namespace otl {

class Poller {
 public:
  struct Event {
    void* udata = nullptr;
    bool readable = false;
    bool writable = false;
    bool eof = false;
  };

  Poller();
  ~Poller();
  Poller(const Poller&) = delete;
  Poller& operator=(const Poller&) = delete;

  bool ok() const { return fd_ >= 0; }
  bool add(int fd, void* udata);       // read interest on, write interest off
  bool add_read(int fd, void* udata);  // read interest only (listening sockets)
  bool set_write(int fd, void* udata, bool enable);
  void remove(int fd);
  int wait(Event* out, int max, int timeout_ms);

 private:
  int fd_ = -1;
};

}  // namespace otl
