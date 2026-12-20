#include "univ.i"
#include "ps0client.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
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

dberr_t ps_put_frm(const char *rel_path, bool deleted, const void *frm_buf,
                   size_t frm_len, uint64_t lsn) noexcept {
  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = ps_ensure_connected();
    if (fd < 0) return DB_IO_ERROR;

    PsFrmMetaHeader hdr{};
    hdr.deleted = deleted ? 1 : 0;
    hdr.frm_len = deleted ? 0 : static_cast<uint32_t>(frm_len);
    if (rel_path) {
      strncpy(hdr.rel_path, rel_path, PS_MAX_PATH_LEN - 1);
    }

    PsRequestHeader req{};
    req.magic = PS_MAGIC;
    req.op = PS_OP_PUT_FRM;
    req.timeline_id = srv_timeline_id;
    req.lsn = lsn;
    req.payload_len = static_cast<uint32_t>(sizeof(hdr) + hdr.frm_len);

    PsResponseHeader resp{};
    bool ok = ps_writev2(fd, &req, sizeof(req), &hdr, sizeof(hdr));
    if (ok && hdr.frm_len > 0 && frm_buf) {
      ok = ps_write_all(fd, frm_buf, hdr.frm_len);
    }
    if (!ok || !ps_read_all(fd, &resp, sizeof(resp)) || resp.magic != PS_MAGIC) {
      tls_sock.reset();
      continue;
    }
    return resp.status == PS_STATUS_OK ? DB_SUCCESS : DB_IO_ERROR;
  }
  return DB_IO_ERROR;
}

static void make_frm_rel_path(char *out, size_t out_sz,
                              const char *table_path) noexcept {
  const char *p = table_path;
  while (p[0] == '.' && p[1] == '/') p += 2;
  while (p[0] == '/') ++p;
  size_t len = strlen(p);
  if (len >= 4 && strcmp(p + len - 4, ".frm") == 0) {
    snprintf(out, out_sz, "./%s", p);
  } else {
    snprintf(out, out_sz, "./%s.frm", p);
  }
}

dberr_t ps_sync_table_frm(const char *table_path, bool deleted,
                          const void *frm_buf, size_t frm_len,
                          uint64_t lsn,
                          const char *fallback_src_table_path) noexcept {
  if (!ps_is_enabled() || !table_path) return DB_SUCCESS;
  char rel_path[PS_MAX_PATH_LEN];
  make_frm_rel_path(rel_path, sizeof(rel_path), table_path);
  if (strstr(rel_path, "#sql") != nullptr) {
    return DB_SUCCESS;
  }
  if (deleted) {
    return ps_put_frm(rel_path, true, nullptr, 0, lsn);
  }
  if (frm_buf && frm_len > 0) {
    return ps_put_frm(rel_path, false, frm_buf, frm_len, lsn);
  }

  char disk_path[PS_MAX_PATH_LEN];
  strncpy(disk_path, rel_path, sizeof(disk_path) - 1);
  disk_path[sizeof(disk_path) - 1] = '\0';
  int fd = ::open(disk_path, O_RDONLY);
  if (fd < 0 && fallback_src_table_path) {
    char src_rel[PS_MAX_PATH_LEN];
    make_frm_rel_path(src_rel, sizeof(src_rel), fallback_src_table_path);
    fd = ::open(src_rel, O_RDONLY);
  }
  if (fd < 0) return DB_SUCCESS;

  struct stat st{};
  if (::fstat(fd, &st) != 0 || st.st_size <= 0 || st.st_size > 1024 * 1024) {
    ::close(fd);
    return DB_SUCCESS;
  }
  size_t sz = static_cast<size_t>(st.st_size);
  void *buf = malloc(sz);
  if (!buf) {
    ::close(fd);
    return DB_OUT_OF_MEMORY;
  }
  bool read_ok = ps_read_all(fd, buf, sz);
  ::close(fd);
  dberr_t err = read_ok ? ps_put_frm(rel_path, false, buf, sz, lsn) : DB_IO_ERROR;
  free(buf);
  return err;
}

uint64_t ps_get_timeline_lsn() noexcept {
  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = ps_ensure_connected();
    if (fd < 0) return 0;

    PsRequestHeader req{};
    req.magic = PS_MAGIC;
    req.op = PS_OP_TIMELINE_INFO;
    req.timeline_id = srv_timeline_id;

    PsResponseHeader resp{};
    if (!ps_write_all(fd, &req, sizeof(req)) ||
        !ps_read_all(fd, &resp, sizeof(resp)) || resp.magic != PS_MAGIC) {
      tls_sock.reset();
      continue;
    }
    return resp.status == PS_STATUS_OK ? resp.lsn : 0;
  }
  return 0;
}
