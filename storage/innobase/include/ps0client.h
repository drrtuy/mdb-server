#ifndef ps0client_h
#define ps0client_h

#include "univ.i"
#include "db0err.h"
#include "pageserver_protocol.h"

extern char *srv_pageserver_socket;
extern ulonglong srv_timeline_id;
extern ulonglong srv_read_lsn;
extern my_bool srv_pageserver_aurora;
extern my_bool srv_pageserver_replica;
extern ulong srv_pageserver_staged_pages;

struct buf_block_t;

inline bool ps_is_enabled() noexcept
{
  return srv_pageserver_socket != nullptr && srv_pageserver_socket[0] != '\0';
}

inline bool ps_aurora_mode_enabled() noexcept
{
  return ps_is_enabled() && srv_pageserver_aurora && !srv_pageserver_replica;
}

inline bool ps_replica_mode_enabled() noexcept
{
  return ps_is_enabled() && srv_pageserver_replica;
}

dberr_t ps_get_page(uint32_t space_id, uint32_t page_no, uint64_t req_lsn,
                    void *buf, size_t len, bool *found) noexcept;

dberr_t ps_put_page(uint32_t space_id, uint32_t page_no, uint64_t lsn,
                    const void *buf, size_t len) noexcept;

void ps_stage_redo_page(uint32_t space_id, uint32_t page_no, uint64_t lsn,
                        const void *buf, size_t len) noexcept;

void ps_mark_page_dirty(uint32_t space_id, uint32_t page_no, uint64_t lsn,
                        buf_block_t *block) noexcept;

dberr_t ps_flush_redo_up_to(uint64_t cpl_lsn, bool force_view = false) noexcept;

void ps_commit_and_schedule_ack(uint64_t commit_lsn, void *mysql_thd) noexcept;

bool ps_has_shadow_page(uint32_t space_id, uint32_t page_no) noexcept;

void ps_replica_poll_and_sync_view(uint64_t *out_max_trx_id,
                                   uint64_t *out_up_limit_id,
                                   void *out_trx_ids_vec) noexcept;

uint64_t ps_get_min_replica_trx_id() noexcept;

dberr_t ps_send_space_meta(uint32_t space_id, uint32_t size_in_pages,
                           bool deleted, const char *rel_path,
                           uint64_t lsn) noexcept;

dberr_t ps_put_frm(const char *rel_path, bool deleted, const void *frm_buf,
                   size_t frm_len, uint64_t lsn) noexcept;

dberr_t ps_sync_table_frm(const char *table_path, bool deleted,
                          const void *frm_buf, size_t frm_len,
                          uint64_t lsn,
                          const char *fallback_src_table_path = nullptr) noexcept;

uint64_t ps_get_timeline_lsn() noexcept;

#endif /* ps0client_h */
