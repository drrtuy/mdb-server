#include "univ.i"
#include "ps0client.h"

#include <errno.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>

namespace {

struct ThreadSocket {
  int fd = -1;
  ~ThreadSocket() {
    if (fd >= 0) {
      ::close(fd);
    }
  }
  void reset() noexcept {
    if (fd >= 0) {
      ::close(fd);
      fd = -1;
    }
  }
};

thread_local ThreadSocket tls_sock;

bool ps_write_all(int fd, const void *buf, size_t len) noexcept {
  const uint8_t *p = static_cast<const uint8_t *>(buf);
  while (len > 0) {
    ssize_t n = ::send(fd, p, len, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    if (n == 0) return false;
    p += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

bool ps_writev2(int fd, const void *b1, size_t l1,
                const void *b2, size_t l2) noexcept {
  iovec iov[2];
  iov[0].iov_base = const_cast<void *>(b1);
  iov[0].iov_len = l1;
  iov[1].iov_base = const_cast<void *>(b2);
  iov[1].iov_len = l2;
  msghdr msg{};
  msg.msg_iov = iov;
  msg.msg_iovlen = 2;
  ssize_t n = ::sendmsg(fd, &msg, MSG_NOSIGNAL);
  if (n == static_cast<ssize_t>(l1 + l2)) {
    return true;
  }
  if (n < 0) {
    if (errno != EINTR) return false;
    n = 0;
  }
  size_t sent = static_cast<size_t>(n);
  if (sent < l1) {
    return ps_write_all(fd, static_cast<const uint8_t *>(b1) + sent, l1 - sent) &&
           ps_write_all(fd, b2, l2);
  }
  return ps_write_all(fd, static_cast<const uint8_t *>(b2) + (sent - l1),
                      l2 - (sent - l1));
}

bool ps_read_all(int fd, void *buf, size_t len) noexcept {
  uint8_t *p = static_cast<uint8_t *>(buf);
  while (len > 0) {
    ssize_t n = ::read(fd, p, len);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    if (n == 0) return false;
    p += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

int ps_ensure_connected() noexcept {
  if (!ps_is_enabled()) return -1;
  if (tls_sock.fd >= 0) return tls_sock.fd;

  int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) return -1;

  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  strncpy(addr.sun_path, srv_pageserver_socket, sizeof(addr.sun_path) - 1);
  if (::connect(fd, reinterpret_cast<const sockaddr *>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return -1;
  }
  tls_sock.fd = fd;
  return fd;
}

}  // namespace

dberr_t ps_get_page(uint32_t space_id, uint32_t page_no, uint64_t req_lsn,
                    void *buf, size_t len, bool *found) noexcept {
  *found = false;
  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = ps_ensure_connected();
    if (fd < 0) return DB_IO_ERROR;

    PsRequestHeader req{};
    req.magic = PS_MAGIC;
    req.op = PS_OP_GET_PAGE;
    req.timeline_id = srv_timeline_id;
    req.space_id = space_id;
    req.page_no = page_no;
    req.lsn = (req_lsn == 0 || req_lsn == ~0ULL) ? srv_read_lsn : req_lsn;
    req.payload_len = static_cast<uint32_t>(len);

    PsResponseHeader resp{};
    if (!ps_write_all(fd, &req, sizeof(req)) ||
        !ps_read_all(fd, &resp, sizeof(resp)) || resp.magic != PS_MAGIC) {
      tls_sock.reset();
      continue;
    }

    if (resp.status == PS_STATUS_NOT_FOUND) {
      *found = false;
      return DB_SUCCESS;
    }
    if (resp.status != PS_STATUS_OK) {
      tls_sock.reset();
      return DB_IO_ERROR;
    }

    size_t to_read = resp.payload_len;
    if (to_read <= len) {
      if (!ps_read_all(fd, buf, to_read)) {
        tls_sock.reset();
        continue;
      }
      if (to_read < len) {
        memset(static_cast<uint8_t *>(buf) + to_read, 0, len - to_read);
      }
    } else {
      if (!ps_read_all(fd, buf, len)) {
        tls_sock.reset();
        continue;
      }
      size_t rem = to_read - len;
      uint8_t drain[1024];
      while (rem > 0) {
        size_t chunk = rem < sizeof(drain) ? rem : sizeof(drain);
        if (!ps_read_all(fd, drain, chunk)) {
          tls_sock.reset();
          break;
        }
        rem -= chunk;
      }
    }
    *found = true;
    return DB_SUCCESS;
  }
  return DB_IO_ERROR;
}

dberr_t ps_put_page(uint32_t space_id, uint32_t page_no, uint64_t lsn,
                    const void *buf, size_t len) noexcept {
  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = ps_ensure_connected();
    if (fd < 0) return DB_IO_ERROR;

    PsRequestHeader req{};
    req.magic = PS_MAGIC;
    req.op = PS_OP_PUT_PAGE;
    req.timeline_id = srv_timeline_id;
    req.space_id = space_id;
    req.page_no = page_no;
    req.lsn = lsn;
    req.payload_len = static_cast<uint32_t>(len);

    PsResponseHeader resp{};
    if (!ps_writev2(fd, &req, sizeof(req), buf, len) ||
        !ps_read_all(fd, &resp, sizeof(resp)) || resp.magic != PS_MAGIC) {
      tls_sock.reset();
      continue;
    }
    return resp.status == PS_STATUS_OK ? DB_SUCCESS : DB_IO_ERROR;
  }
  return DB_IO_ERROR;
}

dberr_t ps_send_space_meta(uint32_t space_id, uint32_t size_in_pages,
                           bool deleted, const char *rel_path,
                           uint64_t lsn) noexcept {
  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = ps_ensure_connected();
    if (fd < 0) return DB_IO_ERROR;

    PsSpaceMetaPayload meta{};
    meta.space_id = space_id;
    meta.size_in_pages = size_in_pages;
    meta.deleted = deleted ? 1 : 0;
    if (rel_path) {
      strncpy(meta.rel_path, rel_path, PS_MAX_PATH_LEN - 1);
    }

    PsRequestHeader req{};
    req.magic = PS_MAGIC;
    req.op = PS_OP_SPACE_META;
    req.timeline_id = srv_timeline_id;
    req.space_id = space_id;
    req.lsn = lsn;
    req.payload_len = sizeof(meta);

    PsResponseHeader resp{};
    if (!ps_writev2(fd, &req, sizeof(req), &meta, sizeof(meta)) ||
        !ps_read_all(fd, &resp, sizeof(resp)) || resp.magic != PS_MAGIC) {
      tls_sock.reset();
      continue;
    }
    return resp.status == PS_STATUS_OK ? DB_SUCCESS : DB_IO_ERROR;
  }
  return DB_IO_ERROR;
}
