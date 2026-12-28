#ifndef PAGESERVER_PROTOCOL_H
#define PAGESERVER_PROTOCOL_H

#include <stdint.h>

#define PS_MAGIC 0x4D444250U /* "MDBP" */
#define PS_MAX_PATH_LEN 256

enum PsOpCode : uint8_t {
  PS_OP_PING          = 1,
  PS_OP_GET_PAGE      = 2,
  PS_OP_PUT_PAGE      = 3,
  PS_OP_BRANCH_CREATE = 4,
  PS_OP_TIMELINE_INFO = 5,
  PS_OP_LIST_SPACES   = 6,
  PS_OP_SPACE_META    = 7,
  PS_OP_PUT_FRM       = 8,
  PS_OP_LIST_FRMS     = 9,
  PS_OP_COMPACT       = 10,
  PS_OP_PUT_REDO      = 11,
  PS_OP_POLL_UPDATES  = 12
};

enum PsRedoRecKind : uint8_t {
  PS_REDO_REC_FULL_INIT = 0,
  PS_REDO_REC_OPS       = 1
};

enum PsPhysRedoOp : uint8_t {
  PS_PHYS_INIT_PAGE = 0x10,
  PS_PHYS_WRITE     = 0x30,
  PS_PHYS_MEMSET    = 0x40,
  PS_PHYS_MEMMOVE   = 0x50
};

enum PsStatus : uint8_t {
  PS_STATUS_OK        = 0,
  PS_STATUS_NOT_FOUND = 1,
  PS_STATUS_ERROR     = 2
};

#pragma pack(push, 1)
struct PsRequestHeader {
  uint32_t magic;
  uint8_t  op;
  uint8_t  reserved[3];
  uint64_t timeline_id;
  uint64_t dst_timeline_id;
  uint32_t space_id;
  uint32_t page_no;
  uint64_t lsn;
  uint32_t payload_len;
};

struct PsResponseHeader {
  uint32_t magic;
  uint8_t  status;
  uint8_t  reserved[3];
  uint64_t lsn;
  uint32_t payload_len;
};

struct PsSpaceMetaPayload {
  uint32_t space_id;
  uint32_t size_in_pages;
  uint8_t  deleted;
  char     rel_path[PS_MAX_PATH_LEN];
};

struct PsSpaceListEntry {
  uint32_t space_id;
  uint32_t size_in_pages;
  uint64_t page0_lsn;
  uint32_t page0_len;
  char     rel_path[PS_MAX_PATH_LEN];
};

struct PsFrmMetaHeader {
  uint8_t  deleted;
  uint32_t frm_len;
  char     rel_path[PS_MAX_PATH_LEN];
};

struct PsPutRedoHeader {
  uint64_t max_trx_id;
  uint64_t up_limit_id;
  uint32_t n_active_trx;
  uint32_t n_page_records;
};

struct PsRedoPageRecordHeader {
  uint32_t space_id;
  uint32_t page_no;
  uint64_t lsn;
  uint8_t  rec_kind;
  uint8_t  reserved[3];
  uint32_t data_len;
};

struct PsPollUpdatesHeader {
  uint64_t cpl_lsn;
  uint64_t max_trx_id;
  uint64_t up_limit_id;
  uint32_t n_active_trx;
  uint32_t n_invalidated_pages;
};

struct PsPageId {
  uint32_t space_id;
  uint32_t page_no;
};
#pragma pack(pop)

static_assert(sizeof(PsRequestHeader) == 44, "PsRequestHeader size");
static_assert(sizeof(PsResponseHeader) == 20, "PsResponseHeader size");
static_assert(sizeof(PsSpaceMetaPayload) == 265, "PsSpaceMetaPayload size");
static_assert(sizeof(PsSpaceListEntry) == 276, "PsSpaceListEntry size");
static_assert(sizeof(PsFrmMetaHeader) == 261, "PsFrmMetaHeader size");
static_assert(sizeof(PsPutRedoHeader) == 24, "PsPutRedoHeader size");
static_assert(sizeof(PsRedoPageRecordHeader) == 24, "PsRedoPageRecordHeader size");
static_assert(sizeof(PsPollUpdatesHeader) == 32, "PsPollUpdatesHeader size");
static_assert(sizeof(PsPageId) == 8, "PsPageId size");

#endif /* PAGESERVER_PROTOCOL_H */
