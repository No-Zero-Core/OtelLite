#include "poller.hpp"

#include <unistd.h>

#include <cerrno>
#include <cstdint>

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
#define OTL_KQUEUE 1
#include <sys/event.h>
#include <sys/time.h>
#else
#define OTL_EPOLL 1
#include <sys/epoll.h>
#endif

namespace otl {

constexpr int kMaxEvents = 256;

#if OTL_KQUEUE

Poller::Poller() : fd_(kqueue()) {}
Poller::~Poller() {
  if (fd_ >= 0) ::close(fd_);
}

bool Poller::add(int fd, void* udata) {
  struct kevent ch[2];
  EV_SET(&ch[0], fd, EVFILT_READ, EV_ADD | EV_ENABLE, 0, 0, udata);
  EV_SET(&ch[1], fd, EVFILT_WRITE, EV_ADD | EV_DISABLE, 0, 0, udata);
  return kevent(fd_, ch, 2, nullptr, 0, nullptr) == 0;
}

bool Poller::add_read(int fd, void* udata) {
  struct kevent ch;
  EV_SET(&ch, fd, EVFILT_READ, EV_ADD | EV_ENABLE, 0, 0, udata);
  return kevent(fd_, &ch, 1, nullptr, 0, nullptr) == 0;
}

bool Poller::set_write(int fd, void* udata, bool enable) {
  struct kevent ch;
  EV_SET(&ch, fd, EVFILT_WRITE, enable ? EV_ENABLE : EV_DISABLE, 0, 0, udata);
  return kevent(fd_, &ch, 1, nullptr, 0, nullptr) == 0;
}

void Poller::remove(int) {}  // closing the descriptor removes its filters

int Poller::wait(Event* out, int max, int timeout_ms) {
  struct kevent evs[kMaxEvents];
  if (max > kMaxEvents) max = kMaxEvents;
  struct timespec ts {
    timeout_ms / 1000, static_cast<long>(timeout_ms % 1000) * 1000000
  };
  const int n = kevent(fd_, nullptr, 0, evs, max, timeout_ms < 0 ? nullptr : &ts);
  if (n <= 0) return 0;
  for (int i = 0; i < n; ++i) {
    out[i].udata = evs[i].udata;
    out[i].readable = evs[i].filter == EVFILT_READ;
    out[i].writable = evs[i].filter == EVFILT_WRITE;
    out[i].eof = (evs[i].flags & (EV_EOF | EV_ERROR)) != 0;
  }
  return n;
}

#else

Poller::Poller() : fd_(epoll_create1(EPOLL_CLOEXEC)) {}
Poller::~Poller() {
  if (fd_ >= 0) ::close(fd_);
}

bool Poller::add(int fd, void* udata) {
  epoll_event ev{};
  ev.events = EPOLLIN | EPOLLRDHUP;
  ev.data.ptr = udata;
  return epoll_ctl(fd_, EPOLL_CTL_ADD, fd, &ev) == 0;
}

bool Poller::add_read(int fd, void* udata) { return add(fd, udata); }

bool Poller::set_write(int fd, void* udata, bool enable) {
  epoll_event ev{};
  ev.events = EPOLLIN | EPOLLRDHUP | (enable ? EPOLLOUT : 0u);
  ev.data.ptr = udata;
  return epoll_ctl(fd_, EPOLL_CTL_MOD, fd, &ev) == 0;
}

void Poller::remove(int fd) { epoll_ctl(fd_, EPOLL_CTL_DEL, fd, nullptr); }

int Poller::wait(Event* out, int max, int timeout_ms) {
  epoll_event evs[kMaxEvents];
  if (max > kMaxEvents) max = kMaxEvents;
  const int n = epoll_wait(fd_, evs, max, timeout_ms);
  if (n <= 0) return 0;
  for (int i = 0; i < n; ++i) {
    const uint32_t e = evs[i].events;
    out[i].udata = evs[i].data.ptr;
    out[i].readable = (e & (EPOLLIN | EPOLLHUP | EPOLLERR | EPOLLRDHUP)) != 0;
    out[i].writable = (e & EPOLLOUT) != 0;
    out[i].eof = (e & (EPOLLHUP | EPOLLERR | EPOLLRDHUP)) != 0;
  }
  return n;
}

#endif

}  // namespace otl
