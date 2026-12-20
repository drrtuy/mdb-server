#ifndef ps0client_h
#define ps0client_h

#include "univ.i"
#include "db0err.h"
#include "pageserver_protocol.h"

extern char *srv_pageserver_socket;
extern ulonglong srv_timeline_id;
extern ulonglong srv_read_lsn;

inline bool ps_is_enabled() noexcept
{
  return srv_pageserver_socket != nullptr && srv_pageserver_socket[0] != '\0';
}

dberr_t ps_get_page(uint32_t space_id, uint32_t page_no, uint64_t req_lsn,
                    void *buf, size_t len, bool *found) noexcept;

dberr_t ps_put_page(uint32_t space_id, uint32_t page_no, uint64_t lsn,
                    const void *buf, size_t len) noexcept;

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
