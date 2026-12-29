#include "univ.i"
#include "ps0client.h"
#include "buf0buf.h"
#include "fil0fil.h"
#include "fsp0fsp.h"
#include "mach0data.h"
#include "trx0sys.h"
#include <my_sys.h>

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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

extern "C" MYSQL_THD thd_increment_pending_ops(MYSQL_THD);
extern "C" void thd_decrement_pending_ops(void *);

namespace {

constexpr size_t kNumStageShards = 64;
constexpr size_t kMaxShadowPerShard = 64;

inline uint64_t make_page_key(uint32_t space_id, uint32_t page_no) noexcept {
  return (static_cast<uint64_t>(space_id) << 32) | page_no;
}

inline size_t page_shard_idx(uint64_t key) noexcept {
  uint64_t h = key ^ (key >> 32);
  h ^= (h >> 16);
  return static_cast<size_t>(h & (kNumStageShards - 1));
}

inline size_t page_fast_slot_idx(uint64_t key) noexcept {
  return static_cast<size_t>((key ^ (key >> 17) ^ (key >> 32)) & 63);
}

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

struct StagedFrame {
  uint64_t lsn = 0;
  const uint8_t *live_ptr = nullptr;
  std::vector<uint8_t> frame;
};

struct alignas(64) StageShard {
  std::mutex mutex;
  std::atomic<uint64_t> epoch{0x9e3779b97f4a7c15ULL};
  std::atomic<uint64_t> fast_seen[64]{};
  std::unordered_map<uint64_t, StagedFrame> frames;
  std::unordered_map<uint64_t, std::vector<uint8_t>> shadow;
};

struct CachedSpaceMeta {
  uint32_t size_in_pages = 0;
  bool deleted = false;
  std::string rel_path;
};

StageShard g_shards[kNumStageShards];
std::atomic<size_t> g_total_staged_count{0};
std::atomic<uint64_t> g_max_staged_lsn{0};

std::mutex g_flush_mutex;
int g_redo_fd = -1;
std::atomic<uint64_t> g_request_ticket{0};
std::atomic<uint64_t> g_completed_ticket{0};

std::atomic<bool> g_bg_flusher_started{false};
std::mutex g_shipper_mutex;
std::condition_variable g_shipper_cv;
std::vector<MYSQL_THD> g_pending_thds;
uint64_t g_pending_lsn = 0;

std::mutex g_meta_mutex;
std::unordered_map<uint32_t, CachedSpaceMeta> g_space_meta_cache;
std::atomic<uint64_t> g_min_replica_trx_id{0};

std::mutex g_replica_mutex;
uint64_t g_replica_seen_lsn = 0;
std::chrono::steady_clock::time_point g_replica_last_poll{};
uint64_t g_cached_max_trx_id = 0;
uint64_t g_cached_up_limit_id = 0;
std::vector<uint64_t> g_cached_active_ids;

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

int ps_ensure_redo_connected() noexcept {
  if (!ps_is_enabled()) return -1;
  if (g_redo_fd >= 0) return g_redo_fd;

  int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) return -1;

  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  strncpy(addr.sun_path, srv_pageserver_socket, sizeof(addr.sun_path) - 1);
  if (::connect(fd, reinterpret_cast<const sockaddr *>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return -1;
  }
  g_redo_fd = fd;
  return fd;
}

void ps_reset_redo_socket() noexcept {
  if (g_redo_fd >= 0) {
    ::close(g_redo_fd);
    g_redo_fd = -1;
  }
}

void stamp_full_crc32_page(uint8_t *page, size_t len) noexcept {
  if (len < 64) return;
  bool all_zero = true;
  for (size_t i = 0; i < len; ++i) {
    if (page[i] != 0) {
      all_zero = false;
      break;
    }
  }
  if (all_zero) return;
  memcpy(page + len - FIL_PAGE_FCRC32_END_LSN, page + FIL_PAGE_LSN + 4, 4);
  const size_t payload = len - FIL_PAGE_FCRC32_CHECKSUM;
  mach_write_to_4(page + payload, my_crc32c(0, page, payload));
}

void append_u16_le(std::vector<uint8_t> &out, uint16_t val) {
  out.push_back(static_cast<uint8_t>(val & 0xFF));
  out.push_back(static_cast<uint8_t>((val >> 8) & 0xFF));
}

void append_u32_le(std::vector<uint8_t> &out, uint32_t val) {
  out.push_back(static_cast<uint8_t>(val & 0xFF));
  out.push_back(static_cast<uint8_t>((val >> 8) & 0xFF));
  out.push_back(static_cast<uint8_t>((val >> 16) & 0xFF));
  out.push_back(static_cast<uint8_t>((val >> 24) & 0xFF));
}

void encode_phys_diff_ops(const uint8_t *base, const uint8_t *target,
                          size_t page_len, std::vector<uint8_t> &ops) {
  size_t i = 0;
  while (i < page_len) {
    while (i + 8 <= page_len &&
           *reinterpret_cast<const uint64_t *>(base + i) ==
               *reinterpret_cast<const uint64_t *>(target + i)) {
      i += 8;
    }
    if (i < page_len && base[i] == target[i]) {
      ++i;
      continue;
    }
    if (i >= page_len) break;
    size_t start = i;
    while (i < page_len) {
      if (i + 8 <= page_len &&
          *reinterpret_cast<const uint64_t *>(base + i) ==
              *reinterpret_cast<const uint64_t *>(target + i)) {
        break;
      }
      if ((i - start) >= 32768) {
        break;
      }
      i += (i + 8 <= page_len) ? 8 : 1;
      if (i > page_len) i = page_len;
    }
    while (i > start + 1 && base[i - 1] == target[i - 1]) {
      --i;
    }
    size_t chunk_len = i - start;
    uint8_t first_b = target[start];
    bool all_same = (chunk_len >= 16);
    if (all_same) {
      for (size_t k = 1; k < chunk_len; ++k) {
        if (target[start + k] != first_b) {
          all_same = false;
          break;
        }
      }
    }
    if (all_same) {
      ops.push_back(PS_PHYS_MEMSET);
      append_u16_le(ops, static_cast<uint16_t>(start));
      append_u16_le(ops, static_cast<uint16_t>(chunk_len));
      ops.push_back(first_b);
    } else {
      ops.push_back(PS_PHYS_WRITE);
      append_u16_le(ops, static_cast<uint16_t>(start));
      append_u16_le(ops, static_cast<uint16_t>(chunk_len));
      ops.insert(ops.end(), target + start, target + start + chunk_len);
    }
  }
}

void ensure_bg_flusher_started() noexcept {
  bool expected = false;
  if (g_bg_flusher_started.compare_exchange_strong(expected, true,
                                                   std::memory_order_relaxed)) {
    std::thread([]() {
      std::vector<MYSQL_THD> batch_thds;
      batch_thds.reserve(128);
      while (true) {
        batch_thds.clear();
        uint64_t target_lsn = 0;
        {
          std::unique_lock<std::mutex> lk(g_shipper_mutex);
          if (g_pending_thds.empty()) {
            g_shipper_cv.wait_for(lk, std::chrono::milliseconds(5));
          }
          if (g_pending_thds.empty() &&
              g_total_staged_count.load(std::memory_order_relaxed) == 0) {
            continue;
          }
          batch_thds.swap(g_pending_thds);
          target_lsn = g_pending_lsn;
          g_pending_lsn = 0;
        }
        if (ps_aurora_mode_enabled()) {
          (void)ps_flush_redo_up_to(
              std::max(target_lsn,
                       g_max_staged_lsn.load(std::memory_order_relaxed)),
              !batch_thds.empty());
        }
        for (MYSQL_THD t : batch_thds) {
          thd_decrement_pending_ops(t);
        }
      }
    }).detach();
  }
}

}  // namespace

void ps_commit_and_schedule_ack(uint64_t commit_lsn, void *mysql_thd) noexcept {
  if (!ps_aurora_mode_enabled()) return;
  ensure_bg_flusher_started();
  uint64_t prev_max = g_max_staged_lsn.load(std::memory_order_relaxed);
  while (commit_lsn > prev_max &&
         !g_max_staged_lsn.compare_exchange_weak(prev_max, commit_lsn,
                                                 std::memory_order_relaxed)) {
  }
  if (mysql_thd != nullptr) {
    if (MYSQL_THD async_thd =
            thd_increment_pending_ops(static_cast<MYSQL_THD>(mysql_thd))) {
      {
        std::lock_guard<std::mutex> lk(g_shipper_mutex);
        g_pending_thds.push_back(async_thd);
        if (commit_lsn > g_pending_lsn) {
          g_pending_lsn = commit_lsn;
        }
      }
      g_shipper_cv.notify_one();
      return;
    }
  }
  (void)ps_flush_redo_up_to(commit_lsn, true);
}

bool ps_has_shadow_page(uint32_t space_id, uint32_t page_no) noexcept {
  const uint64_t key = make_page_key(space_id, page_no);
  StageShard &shard = g_shards[page_shard_idx(key)];
  std::lock_guard<std::mutex> g(shard.mutex);
  return shard.shadow.find(key) != shard.shadow.end() ||
         shard.frames.find(key) != shard.frames.end();
}

void ps_mark_page_dirty(uint32_t space_id, uint32_t page_no, uint64_t lsn,
                        const void *live_frame) noexcept {
  if (!ps_is_enabled() || srv_pageserver_replica) {
    return;
  }
  const uint64_t key = make_page_key(space_id, page_no);
  StageShard &shard = g_shards[page_shard_idx(key)];
  const size_t fast_idx = page_fast_slot_idx(key);
  if (live_frame) {
    const uint64_t cur_epoch = shard.epoch.load(std::memory_order_relaxed);
    const uint64_t expected_tag = (key ^ cur_epoch) | 1ULL;
    if (shard.fast_seen[fast_idx].load(std::memory_order_relaxed) ==
        expected_tag) {
      return;
    }
  }
  const uint64_t eff_lsn = lsn ? lsn : 8204;
  bool is_new = false;
  {
    std::lock_guard<std::mutex> g(shard.mutex);
    auto &slot = shard.frames[key];
    if (slot.lsn == 0) {
      is_new = true;
    }
    if (eff_lsn > slot.lsn) {
      slot.lsn = eff_lsn;
    }
    if (live_frame) {
      slot.live_ptr = static_cast<const uint8_t *>(live_frame);
      slot.frame.clear();
      const uint64_t tag =
          (key ^ shard.epoch.load(std::memory_order_relaxed)) | 1ULL;
      shard.fast_seen[fast_idx].store(tag, std::memory_order_relaxed);
    }
  }
  if (is_new) {
    ensure_bg_flusher_started();
    size_t total =
        g_total_staged_count.fetch_add(1, std::memory_order_relaxed) + 1;
    if (total >= srv_pageserver_staged_pages) {
      g_shipper_cv.notify_one();
    }
  }
}

void ps_stage_redo_page(uint32_t space_id, uint32_t page_no, uint64_t lsn,
                        const void *buf, size_t len) noexcept {
  if (!ps_is_enabled() || srv_pageserver_replica || !buf || len == 0 || len > 65536) {
    return;
  }
  ensure_bg_flusher_started();
  uint64_t eff_lsn = lsn;
  if (eff_lsn == 0 && len >= FIL_PAGE_LSN + 8) {
    eff_lsn = mach_read_from_8(static_cast<const uint8_t *>(buf) + FIL_PAGE_LSN);
  }
  if (eff_lsn == 0) {
    eff_lsn = 8204;
  }

  const uint64_t key = make_page_key(space_id, page_no);
  StageShard &shard = g_shards[page_shard_idx(key)];
  const size_t fast_idx = page_fast_slot_idx(key);
  bool is_new = false;
  {
    std::lock_guard<std::mutex> g(shard.mutex);
    auto &slot = shard.frames[key];
    if (slot.lsn == 0) {
      is_new = true;
    }
    slot.lsn = std::max(slot.lsn, eff_lsn);
    slot.live_ptr = nullptr;
    shard.fast_seen[fast_idx].store(0, std::memory_order_relaxed);
    if (slot.frame.size() != len) {
      slot.frame.resize(len);
    }
    memcpy(slot.frame.data(), buf, len);
  }

  uint64_t prev_max = g_max_staged_lsn.load(std::memory_order_relaxed);
  while (eff_lsn > prev_max &&
         !g_max_staged_lsn.compare_exchange_weak(prev_max, eff_lsn,
                                                 std::memory_order_relaxed)) {
  }

  if (is_new) {
    size_t total =
        g_total_staged_count.fetch_add(1, std::memory_order_relaxed) + 1;
    if (total >= srv_pageserver_staged_pages) {
      g_shipper_cv.notify_one();
    }
  }
}

dberr_t ps_flush_redo_up_to(uint64_t cpl_lsn, bool force_view) noexcept {
  if (!ps_is_enabled() || srv_pageserver_replica) {
    return DB_SUCCESS;
  }
  if (g_total_staged_count.load(std::memory_order_relaxed) == 0 && !force_view) {
    return DB_SUCCESS;
  }

  const uint64_t my_ticket =
      g_request_ticket.fetch_add(1, std::memory_order_relaxed) + 1;
  std::lock_guard<std::mutex> flush_guard(g_flush_mutex);
  if (g_completed_ticket.load(std::memory_order_relaxed) >= my_ticket) {
    return DB_SUCCESS;
  }
  const uint64_t batch_ticket =
      g_request_ticket.load(std::memory_order_relaxed);

  trx_ids_t active_ids;
  trx_id_t max_trx_id = trx_sys.get_max_trx_id();
  trx_id_t up_limit_id = max_trx_id;
  if (max_trx_id > 0) {
    (void)trx_sys.snapshot_ids(active_ids, max_trx_id);
    if (!active_ids.empty()) {
      std::sort(active_ids.begin(), active_ids.end());
      up_limit_id = active_ids.front();
    } else {
      up_limit_id = max_trx_id;
    }
  }

  std::vector<uint8_t> payload;
  payload.reserve(sizeof(PsPutRedoHeader) + active_ids.size() * 8 + 4096);
  PsPutRedoHeader rhdr{};
  rhdr.max_trx_id = max_trx_id;
  rhdr.up_limit_id = up_limit_id;
  rhdr.n_active_trx = static_cast<uint32_t>(active_ids.size());
  rhdr.n_page_records = 0;
  payload.insert(payload.end(),
                 reinterpret_cast<const uint8_t *>(&rhdr),
                 reinterpret_cast<const uint8_t *>(&rhdr) + sizeof(rhdr));
  for (trx_id_t tid : active_ids) {
    uint64_t v = static_cast<uint64_t>(tid);
    payload.insert(payload.end(),
                   reinterpret_cast<const uint8_t *>(&v),
                   reinterpret_cast<const uint8_t *>(&v) + 8);
  }

  uint32_t n_page_records = 0;
  uint64_t eff_cpl =
      std::max(cpl_lsn, g_max_staged_lsn.load(std::memory_order_relaxed));
  std::vector<uint8_t> ops;
  ops.reserve(512);

  for (size_t s = 0; s < kNumStageShards; ++s) {
    StageShard &shard = g_shards[s];
    std::unordered_map<uint64_t, StagedFrame> local_frames;
    {
      std::lock_guard<std::mutex> sg(shard.mutex);
      if (shard.frames.empty()) continue;
      shard.epoch.fetch_add(0x9e3779b97f4a7c15ULL, std::memory_order_relaxed);
      for (size_t i = 0; i < 64; ++i) {
        shard.fast_seen[i].store(0, std::memory_order_relaxed);
      }
      g_total_staged_count.fetch_sub(shard.frames.size(),
                                     std::memory_order_relaxed);
      local_frames.swap(shard.frames);
    }

    for (auto &kv : local_frames) {
      const uint64_t key = kv.first;
      const uint32_t space_id = static_cast<uint32_t>(key >> 32);
      const uint32_t page_no = static_cast<uint32_t>(key & 0xFFFFFFFFULL);
      uint64_t rec_lsn = kv.second.lsn;
      std::vector<uint8_t> &stamped = kv.second.frame;
      if (stamped.empty() && kv.second.live_ptr != nullptr) {
        stamped.resize(srv_page_size);
        memcpy(stamped.data(), kv.second.live_ptr, srv_page_size);
      }
      if (stamped.empty()) continue;
      const size_t len = stamped.size();
      if (len >= FIL_PAGE_LSN + 8) {
        const uint64_t page_lsn = mach_read_from_8(stamped.data() + FIL_PAGE_LSN);
        if (page_lsn > rec_lsn) {
          rec_lsn = page_lsn;
        } else if (page_lsn == 0 && rec_lsn > 0) {
          mach_write_to_8(stamped.data() + FIL_PAGE_LSN, rec_lsn);
        }
      }
      stamp_full_crc32_page(stamped.data(), len);

      ops.clear();
      {
        std::lock_guard<std::mutex> sg(shard.mutex);
        auto it = shard.shadow.find(key);
        if (it == shard.shadow.end() || it->second.size() != len) {
          ops.push_back(PS_PHYS_INIT_PAGE);
          append_u32_le(ops, static_cast<uint32_t>(len));
          std::vector<uint8_t> init_base(len, 0);
          if (len >= 38) {
            mach_write_to_4(init_base.data() + 4, page_no);
            memset(init_base.data() + 8, 0xFF, 8);
            mach_write_to_4(init_base.data() + 34, space_id);
          }
          encode_phys_diff_ops(init_base.data(), stamped.data(), len, ops);
          while (shard.shadow.size() >= kMaxShadowPerShard) {
            shard.shadow.erase(shard.shadow.begin());
          }
          shard.shadow[key] = std::move(stamped);
        } else {
          encode_phys_diff_ops(it->second.data(), stamped.data(), len, ops);
          it->second = std::move(stamped);
        }
      }
      if (!ops.empty()) {
        if (rec_lsn > eff_cpl) {
          eff_cpl = rec_lsn;
        }
        PsRedoPageRecordHeader phdr{};
        phdr.space_id = space_id;
        phdr.page_no = page_no;
        phdr.lsn = rec_lsn;
        phdr.rec_kind = PS_REDO_REC_OPS;
        phdr.data_len = static_cast<uint32_t>(ops.size());
        payload.insert(payload.end(),
                       reinterpret_cast<const uint8_t *>(&phdr),
                       reinterpret_cast<const uint8_t *>(&phdr) + sizeof(phdr));
        payload.insert(payload.end(), ops.begin(), ops.end());
        ++n_page_records;
      }
    }
  }

  if (n_page_records == 0 && !force_view) {
    g_completed_ticket.store(batch_ticket, std::memory_order_relaxed);
    return DB_SUCCESS;
  }

  memcpy(payload.data() + offsetof(PsPutRedoHeader, n_page_records),
         &n_page_records, sizeof(n_page_records));

  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = ps_ensure_redo_connected();
    if (fd < 0) return DB_IO_ERROR;

    PsRequestHeader req{};
    req.magic = PS_MAGIC;
    req.op = PS_OP_PUT_REDO;
    req.timeline_id = srv_timeline_id;
    req.lsn = eff_cpl;
    req.payload_len = static_cast<uint32_t>(payload.size());

    PsResponseHeader resp{};
    uint64_t min_replica_trx = 0;
    if (!ps_writev2(fd, &req, sizeof(req), payload.data(), payload.size()) ||
        !ps_read_all(fd, &resp, sizeof(resp)) || resp.magic != PS_MAGIC) {
      ps_reset_redo_socket();
      continue;
    }
    if (resp.payload_len >= 8) {
      if (!ps_read_all(fd, &min_replica_trx, 8)) {
        ps_reset_redo_socket();
        continue;
      }
      size_t rem = resp.payload_len - 8;
      uint8_t drain[256];
      bool drain_ok = true;
      while (rem > 0) {
        size_t chunk = rem < sizeof(drain) ? rem : sizeof(drain);
        if (!ps_read_all(fd, drain, chunk)) {
          ps_reset_redo_socket();
          drain_ok = false;
          break;
        }
        rem -= chunk;
      }
      if (!drain_ok) continue;
      g_min_replica_trx_id.store(min_replica_trx, std::memory_order_relaxed);
    } else if (resp.payload_len > 0) {
      uint8_t drain[8];
      if (!ps_read_all(fd, drain, resp.payload_len)) {
        ps_reset_redo_socket();
        continue;
      }
    }
    if (resp.status == PS_STATUS_OK) {
      g_completed_ticket.store(batch_ticket, std::memory_order_relaxed);
      return DB_SUCCESS;
    }
    return DB_IO_ERROR;
  }
  return DB_IO_ERROR;
}

uint64_t ps_get_min_replica_trx_id() noexcept {
  return g_min_replica_trx_id.load(std::memory_order_relaxed);
}

void ps_replica_poll_and_sync_view(uint64_t *out_max_trx_id,
                                   uint64_t *out_up_limit_id,
                                   void *out_trx_ids_vec) noexcept {
  if (!ps_replica_mode_enabled()) return;
  std::lock_guard<std::mutex> g(g_replica_mutex);

  auto now = std::chrono::steady_clock::now();
  if (g_cached_max_trx_id > 0 &&
      std::chrono::duration_cast<std::chrono::microseconds>(
          now - g_replica_last_poll)
              .count() < 500) {
    if (out_max_trx_id) *out_max_trx_id = g_cached_max_trx_id;
    if (out_up_limit_id) *out_up_limit_id = g_cached_up_limit_id;
    if (out_trx_ids_vec) {
      auto *ids = static_cast<trx_ids_t *>(out_trx_ids_vec);
      ids->clear();
      for (uint64_t tid : g_cached_active_ids) {
        ids->push_back(tid);
      }
    }
    return;
  }

  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = ps_ensure_connected();
    if (fd < 0) return;

    PsRequestHeader req{};
    req.magic = PS_MAGIC;
    req.op = PS_OP_POLL_UPDATES;
    req.timeline_id = srv_timeline_id;
    req.page_no = static_cast<uint32_t>(getpid());
    req.lsn = g_replica_seen_lsn;
    req.payload_len = 8;

    uint64_t oldest_view_trx = g_cached_up_limit_id;
    PsResponseHeader resp{};
    if (!ps_writev2(fd, &req, sizeof(req), &oldest_view_trx, 8) ||
        !ps_read_all(fd, &resp, sizeof(resp)) || resp.magic != PS_MAGIC ||
        resp.status != PS_STATUS_OK ||
        resp.payload_len < sizeof(PsPollUpdatesHeader)) {
      tls_sock.reset();
      continue;
    }

    std::vector<uint8_t> buf(resp.payload_len);
    if (!ps_read_all(fd, buf.data(), buf.size())) {
      tls_sock.reset();
      continue;
    }

    PsPollUpdatesHeader hdr{};
    memcpy(&hdr, buf.data(), sizeof(hdr));
    size_t expected = sizeof(hdr) +
                      size_t(hdr.n_active_trx) * 8 +
                      size_t(hdr.n_invalidated_pages) * sizeof(PsPageId);
    if (buf.size() < expected) return;

    const uint64_t *active_ptr =
        reinterpret_cast<const uint64_t *>(buf.data() + sizeof(hdr));
    const PsPageId *pages_ptr = reinterpret_cast<const PsPageId *>(
        buf.data() + sizeof(hdr) + size_t(hdr.n_active_trx) * 8);

    if (hdr.cpl_lsn > g_replica_seen_lsn) {
      srv_read_lsn = hdr.cpl_lsn;
      std::vector<uint8_t> tmp_frame(srv_page_size);
      for (uint32_t i = 0; i < hdr.n_invalidated_pages; ++i) {
        const uint32_t sid = pages_ptr[i].space_id;
        const uint32_t pno = pages_ptr[i].page_no;
        mysql_mutex_lock(&fil_system.mutex);
        if (fil_space_t *space = fil_space_get_by_id(sid)) {
          if (pno + 1 > space->size) {
            space->size = pno + 1;
            if (fil_node_t *node = UT_LIST_GET_FIRST(space->chain)) {
              node->size = space->size;
              if (node->is_open()) {
                int rc = ftruncate(node->handle,
                                   os_offset_t(space->size) << srv_page_size_shift);
                (void)rc;
              }
            }
          }
        }
        mysql_mutex_unlock(&fil_system.mutex);

        const page_id_t pid(sid, pno);
        buf_pool_t::hash_chain &chain = buf_pool.page_hash.cell_get(pid.fold());
        if (!buf_pool.page_hash_contains(pid, chain)) {
          continue;
        }
        bool found = false;
        if (ps_get_page(sid, pno, hdr.cpl_lsn, tmp_frame.data(),
                        srv_page_size, &found) != DB_SUCCESS || !found) {
          continue;
        }
        page_hash_latch &hash_lock = buf_pool.page_hash.lock_get(chain);
        hash_lock.lock_shared();
        buf_page_t *bpage = buf_pool.page_hash.get(pid, chain);
        if (bpage && bpage->frame) {
          bpage->lock.x_lock();
          memcpy(bpage->frame, tmp_frame.data(), srv_page_size);
          bpage->lock.x_unlock();
        }
        hash_lock.unlock_shared();
      }
      g_replica_seen_lsn = hdr.cpl_lsn;
    }

    if (hdr.max_trx_id > trx_sys.get_max_trx_id()) {
      trx_sys.init_max_trx_id(hdr.max_trx_id);
    }

    uint64_t eff_max = hdr.max_trx_id ? hdr.max_trx_id : trx_sys.get_max_trx_id();
    uint64_t eff_up = hdr.max_trx_id ? hdr.up_limit_id : eff_max;
    g_cached_max_trx_id = eff_max;
    g_cached_up_limit_id = eff_up;
    g_cached_active_ids.assign(active_ptr, active_ptr + hdr.n_active_trx);
    g_replica_last_poll = now;
    if (out_max_trx_id) *out_max_trx_id = eff_max;
    if (out_up_limit_id) *out_up_limit_id = eff_up;
    if (out_trx_ids_vec) {
      auto *ids = static_cast<trx_ids_t *>(out_trx_ids_vec);
      ids->clear();
      for (uint32_t i = 0; i < hdr.n_active_trx; ++i) {
        ids->push_back(active_ptr[i]);
      }
    }
    return;
  }
}

dberr_t ps_get_page(uint32_t space_id, uint32_t page_no, uint64_t req_lsn,
                    void *buf, size_t len, bool *found) noexcept {
  *found = false;
  const uint64_t eff_req_lsn =
      (req_lsn == 0 || req_lsn == ~0ULL) ? srv_read_lsn : req_lsn;
  const uint64_t key = make_page_key(space_id, page_no);
  StageShard &shard = g_shards[page_shard_idx(key)];
  if (ps_aurora_mode_enabled() && eff_req_lsn == ~0ULL) {
    std::lock_guard<std::mutex> g(shard.mutex);
    auto it = shard.frames.find(key);
    if (it != shard.frames.end()) {
      if (it->second.frame.size() == len) {
        stamp_full_crc32_page(it->second.frame.data(), len);
        memcpy(buf, it->second.frame.data(), len);
        *found = true;
        return DB_SUCCESS;
      }
      if (it->second.live_ptr != nullptr && len == srv_page_size) {
        memcpy(buf, it->second.live_ptr, len);
        stamp_full_crc32_page(static_cast<uint8_t *>(buf), len);
        *found = true;
        return DB_SUCCESS;
      }
    }
    auto sit = shard.shadow.find(key);
    if (sit != shard.shadow.end() && sit->second.size() == len) {
      memcpy(buf, sit->second.data(), len);
      *found = true;
      return DB_SUCCESS;
    }
  }
  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = ps_ensure_connected();
    if (fd < 0) return DB_IO_ERROR;

    PsRequestHeader req{};
    req.magic = PS_MAGIC;
    req.op = PS_OP_GET_PAGE;
    req.timeline_id = srv_timeline_id;
    req.space_id = space_id;
    req.page_no = page_no;
    req.lsn = eff_req_lsn;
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
    if (ps_aurora_mode_enabled() && len == 16384 && eff_req_lsn == ~0ULL) {
      std::lock_guard<std::mutex> g(shard.mutex);
      if (shard.shadow.find(key) == shard.shadow.end()) {
        while (shard.shadow.size() >= kMaxShadowPerShard) {
          shard.shadow.erase(shard.shadow.begin());
        }
        shard.shadow.emplace(
            key, std::vector<uint8_t>(static_cast<const uint8_t *>(buf),
                                      static_cast<const uint8_t *>(buf) + len));
      }
    }
    *found = true;
    return DB_SUCCESS;
  }
  return DB_IO_ERROR;
}

dberr_t ps_put_page(uint32_t space_id, uint32_t page_no, uint64_t lsn,
                    const void *buf, size_t len) noexcept {
  if (srv_pageserver_replica) {
    return DB_SUCCESS;
  }
  if (ps_aurora_mode_enabled()) {
    ps_stage_redo_page(space_id, page_no, lsn, buf, len);
    return DB_SUCCESS;
  }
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
  if (srv_pageserver_replica) {
    return DB_SUCCESS;
  }
  if (deleted) {
    for (size_t s = 0; s < kNumStageShards; ++s) {
      StageShard &shard = g_shards[s];
      std::lock_guard<std::mutex> sg(shard.mutex);
      for (auto it = shard.shadow.begin(); it != shard.shadow.end(); ) {
        if (static_cast<uint32_t>(it->first >> 32) == space_id) {
          it = shard.shadow.erase(it);
        } else {
          ++it;
        }
      }
      for (auto it = shard.frames.begin(); it != shard.frames.end(); ) {
        if (static_cast<uint32_t>(it->first >> 32) == space_id) {
          it = shard.frames.erase(it);
          g_total_staged_count.fetch_sub(1, std::memory_order_relaxed);
        } else {
          ++it;
        }
      }
    }
  }
  {
    std::lock_guard<std::mutex> g(g_meta_mutex);
    auto it = g_space_meta_cache.find(space_id);
    const char *p = rel_path ? rel_path : "";
    if (!deleted && it != g_space_meta_cache.end() && !it->second.deleted &&
        it->second.size_in_pages >= size_in_pages &&
        (p[0] == '\0' || it->second.rel_path == p)) {
      return DB_SUCCESS;
    }
    auto &entry = g_space_meta_cache[space_id];
    entry.size_in_pages = deleted ? 0 : std::max(entry.size_in_pages, size_in_pages);
    entry.deleted = deleted;
    if (p[0] != '\0') {
      entry.rel_path = p;
    }
  }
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
  if (srv_pageserver_replica) {
    return DB_SUCCESS;
  }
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
  if (!ps_is_enabled() || srv_pageserver_replica || !table_path) return DB_SUCCESS;
  if (ps_aurora_mode_enabled()) {
    (void)ps_flush_redo_up_to(lsn, false);
  }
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
