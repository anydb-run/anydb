#define _POSIX_C_SOURCE 200809L
#include <pthread.h>
#include <setjmp.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef uintptr_t (*pg_v1_fn)(void *fcinfo);

extern int anydb_abi_set_errmsg(const char *msg);
extern int anydb_abi_set_errdetail(const char *msg);
extern int anydb_abi_set_errhint(const char *msg);
extern void anydb_abi_elog_finish(int elevel, const char *msg);
extern void anydb_abi_strinfo_append(void *str, const char *buf, int len);
extern void *anydb_abi_palloc_fmt(const char *buf, int len);
extern void pfree(void *pointer);

/*
 * PG_exception_stack and error_context_stack are plain non-TLS globals in PostgreSQL headers,
 * so dynamic extensions link to them with normal ELF GLOB_DAT relocations, while the per-thread
 * jump stack lives in TLS and keeps PG_exception_stack synchronized across anydb cores.
 */
sigjmp_buf *PG_exception_stack = NULL;
void *error_context_stack = NULL;
static _Thread_local sigjmp_buf *anydb_tls_jmp_stack = NULL;

/*
 * Every `PgAbiHost` on every worker core shares these process-global C symbols. A
 * whole invocation is therefore serialized process-wide: the outermost entry takes
 * the mutex, nested host callbacks on the same thread only bump the depth counter.
 */
static pthread_mutex_t anydb_abi_global_lock = PTHREAD_MUTEX_INITIALIZER;
static _Thread_local int anydb_tls_global_lock_depth = 0;

void anydb_abi_exclusive_enter(void) {
  if (anydb_tls_global_lock_depth++ == 0) {
    pthread_mutex_lock(&anydb_abi_global_lock);
  }
}

void anydb_abi_exclusive_leave(void) {
  if (anydb_tls_global_lock_depth > 0) {
    anydb_tls_global_lock_depth--;
    if (anydb_tls_global_lock_depth == 0) {
      pthread_mutex_unlock(&anydb_abi_global_lock);
    }
  }
}
/* Rust `AbiScope` mirrors `(tenant, database)` into these thread-local slots,
 * so every C-side jump frame, error buffer and memory arena stays scoped to the
 * database that entered the call chain. */
static _Thread_local uint64_t anydb_tls_scope_tenant = 0;
static _Thread_local uint64_t anydb_tls_scope_db = 0;
static _Thread_local int anydb_tls_scope_active = 0;
volatile int InterruptPending = 0;

void anydb_abi_scope_set(uint64_t tenant_id, uint64_t db_id) {
  anydb_tls_scope_tenant = tenant_id;
  anydb_tls_scope_db = db_id;
  anydb_tls_scope_active = 1;
}

void anydb_abi_scope_clear(void) {
  anydb_tls_scope_tenant = 0;
  anydb_tls_scope_db = 0;
  anydb_tls_scope_active = 0;
}

int anydb_abi_scope_current(uint64_t *tenant_id, uint64_t *db_id) {
  if (tenant_id == NULL || db_id == NULL) {
    return 0;
  }
  *tenant_id = anydb_tls_scope_tenant;
  *db_id = anydb_tls_scope_db;
  return anydb_tls_scope_active;
}

/* Core global pointers exported for PostgreSQL extensions. */
void *TopMemoryContext = NULL;
void *CurrentMemoryContext = NULL;
uint64_t SPI_processed = 0;
void *SPI_tuptable = NULL;
int SPI_result = 0;
char *Dynamic_library_path = "$libdir";
void *ProcessUtility_hook = NULL;
void *ExecutorStart_hook = NULL;
void *ExecutorEnd_hook = NULL;
void *check_password_hook = NULL;

/*
 * A mounted PluginHost enables cooperative interrupt polling: every protected call frame that
 * runs with a host mounted adds one unit to the process-wide `InterruptPending` count, so
 * `CHECK_FOR_INTERRUPTS()` reaches `ProcessInterrupts()`.  Each frame records whether it added a
 * unit in an immutable local and subtracts exactly that unit when it ends, including through
 * `siglongjmp`, so concurrent threads, nested calls and abnormal unwinds can neither clear the
 * flag early nor leak it at a non-zero value.
 */
static _Thread_local int anydb_tls_host_depth = 0;
/* Outermost protected call frame, used by check_stack_depth() to bound C recursion. */
static _Thread_local uintptr_t anydb_tls_stack_base = 0;
static _Thread_local int anydb_tls_call_depth = 0;

void anydb_abi_host_enter(void) { anydb_tls_host_depth++; }

void anydb_abi_host_leave(void) {
  if (anydb_tls_host_depth > 0) {
    anydb_tls_host_depth--;
  }
}

uintptr_t anydb_abi_stack_base(void) { return anydb_tls_stack_base; }

/* Returns 1 when this frame contributes one unit to `InterruptPending`. */
static int anydb_interrupt_region_enter(void) {
  if (anydb_tls_host_depth <= 0) {
    return 0;
  }
  __atomic_add_fetch(&InterruptPending, 1, __ATOMIC_ACQ_REL);
  return 1;
}

static void anydb_interrupt_region_leave(int armed) {
  if (armed != 0) {
    __atomic_sub_fetch(&InterruptPending, 1, __ATOMIC_ACQ_REL);
  }
}

/* Records the outermost jump frame as the stack base for check_stack_depth(). */
static void anydb_call_frame_enter(sigjmp_buf *jmp) {
  if (anydb_tls_call_depth == 0) {
    anydb_tls_stack_base = (uintptr_t)jmp;
  }
  anydb_tls_call_depth++;
}

static void anydb_call_frame_leave(void) {
  anydb_tls_call_depth--;
  if (anydb_tls_call_depth == 0) {
    anydb_tls_stack_base = 0;
  }
}

uintptr_t anydb_abi_call_v1(pg_v1_fn fn, void *fcinfo, int *jumped) {
  sigjmp_buf local_jmp;
  sigjmp_buf *prev_tls = anydb_tls_jmp_stack;
  sigjmp_buf *prev_global = PG_exception_stack;
  anydb_abi_exclusive_enter();
  /* Set before sigsetjmp and never reassigned, so siglongjmp preserves it. */
  const int armed = anydb_interrupt_region_enter();
  anydb_call_frame_enter(&local_jmp);
  anydb_tls_jmp_stack = &local_jmp;
  PG_exception_stack = &local_jmp;
  if (sigsetjmp(local_jmp, 0) == 0) {
    uintptr_t res = fn(fcinfo);
    anydb_tls_jmp_stack = prev_tls;
    PG_exception_stack = prev_global;
    anydb_interrupt_region_leave(armed);
    anydb_call_frame_leave();
    *jumped = 0;
    anydb_abi_exclusive_leave();
    return res;
  }
  anydb_tls_jmp_stack = prev_tls;
  PG_exception_stack = prev_global;
  anydb_interrupt_region_leave(armed);
  anydb_call_frame_leave();
  *jumped = 1;
  anydb_abi_exclusive_leave();
  return 0;
}

/*
 * Runs an optional extension initializer/destructor inside a sigsetjmp frame.  Returning the
 * error to Rust lets the loader reclaim the library instead of falling through errfinish() into
 * pg_unreachable() when no jump target exists.
 */
int anydb_abi_call_init(void (*fn)(void)) {
  sigjmp_buf local_jmp;
  sigjmp_buf *prev_tls = anydb_tls_jmp_stack;
  sigjmp_buf *prev_global = PG_exception_stack;
  anydb_abi_exclusive_enter();
  const int armed = anydb_interrupt_region_enter();
  anydb_call_frame_enter(&local_jmp);
  anydb_tls_jmp_stack = &local_jmp;
  PG_exception_stack = &local_jmp;
  if (sigsetjmp(local_jmp, 0) == 0) {
    fn();
    anydb_tls_jmp_stack = prev_tls;
    PG_exception_stack = prev_global;
    anydb_interrupt_region_leave(armed);
    anydb_call_frame_leave();
    anydb_abi_exclusive_leave();
    return 0;
  }
  anydb_tls_jmp_stack = prev_tls;
  PG_exception_stack = prev_global;
  anydb_interrupt_region_leave(armed);
  anydb_call_frame_leave();
  anydb_abi_exclusive_leave();
  return 1;
}

_Noreturn void anydb_abi_longjmp(void) {
  sigjmp_buf *target = anydb_tls_jmp_stack != NULL ? anydb_tls_jmp_stack : PG_exception_stack;
  if (target != NULL) {
    siglongjmp(*target, 1);
  }
  /*
   * PostgreSQL's errfinish() is declared noreturn, so returning would run off the end of the
   * caller.  Abort loudly instead of corrupting the process with undefined control flow.
   */
  abort();
}

void *anydb_abi_get_current_mcxt(void) {
  anydb_abi_exclusive_enter();
  void *cxt = CurrentMemoryContext;
  anydb_abi_exclusive_leave();
  return cxt;
}
void anydb_abi_set_current_mcxt(void *cxt) {
  anydb_abi_exclusive_enter();
  CurrentMemoryContext = cxt;
  anydb_abi_exclusive_leave();
}
void *anydb_abi_get_top_mcxt(void) {
  anydb_abi_exclusive_enter();
  void *cxt = TopMemoryContext;
  anydb_abi_exclusive_leave();
  return cxt;
}
void anydb_abi_set_top_mcxt(void *cxt) {
  anydb_abi_exclusive_enter();
  TopMemoryContext = cxt;
  anydb_abi_exclusive_leave();
}
void anydb_abi_set_spi_state(uint64_t processed, void *tuptable, int result) {
  SPI_processed = processed;
  SPI_tuptable = tuptable;
  SPI_result = result;
}

/* Formats into `buf` and returns vsnprintf's untruncated length (C99 semantics). */
static int format_va(char *buf, size_t cap, const char *fmt, va_list ap) {
  va_list copy;
  va_copy(copy, ap);
  int n = vsnprintf(buf, cap, fmt, copy);
  va_end(copy);
  if (n < 0) {
    if (cap > 0 && buf != NULL) {
      buf[0] = '\0';
    }
    return 0;
  }
  return n;
}

/* Formats into a freshly palloc'd buffer large enough for the untruncated result. */
static char *format_alloc(const char *fmt, va_list ap) {
  char stack_buf[4096];
  va_list copy;
  va_copy(copy, ap);
  int n = vsnprintf(stack_buf, sizeof(stack_buf), fmt, copy);
  va_end(copy);
  if (n < 0) {
    return NULL;
  }
  if ((size_t)n < sizeof(stack_buf)) {
    return (char *)anydb_abi_palloc_fmt(stack_buf, n);
  }
  char *heap_buf = (char *)malloc((size_t)n + 1);
  if (heap_buf == NULL) {
    return NULL;
  }
  va_list copy2;
  va_copy(copy2, ap);
  int m = vsnprintf(heap_buf, (size_t)n + 1, fmt, copy2);
  va_end(copy2);
  if (m < 0) {
    free(heap_buf);
    return NULL;
  }
  /* The second format call cannot need more than the probed length. */
  if ((size_t)m > (size_t)n) {
    m = n;
  }
  char *out = (char *)anydb_abi_palloc_fmt(heap_buf, m);
  free(heap_buf);
  return out;
}

int errmsg(const char *fmt, ...) {
  char buf[2048];
  va_list ap;
  va_start(ap, fmt);
  format_va(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  return anydb_abi_set_errmsg(buf);
}

int errmsg_internal(const char *fmt, ...) {
  char buf[2048];
  va_list ap;
  va_start(ap, fmt);
  format_va(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  return anydb_abi_set_errmsg(buf);
}

int errdetail(const char *fmt, ...) {
  char buf[2048];
  va_list ap;
  va_start(ap, fmt);
  format_va(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  return anydb_abi_set_errdetail(buf);
}

int errhint(const char *fmt, ...) {
  char buf[2048];
  va_list ap;
  va_start(ap, fmt);
  format_va(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  return anydb_abi_set_errhint(buf);
}

void elog_finish(int elevel, const char *fmt, ...) {
  char buf[2048];
  va_list ap;
  va_start(ap, fmt);
  format_va(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  anydb_abi_elog_finish(elevel, buf);
}

void appendStringInfo(void *str, const char *fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  char *buf = format_alloc(fmt, ap);
  va_end(ap);
  if (buf != NULL) {
    anydb_abi_strinfo_append(str, buf, (int)strlen(buf));
    /* The formatted copy is only a temporary; release it instead of leaking into the arena. */
    pfree(buf);
  }
}

char *psprintf(const char *fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  char *buf = format_alloc(fmt, ap);
  va_end(ap);
  return buf;
}

/*
 * PostgreSQL's `pg_sprintf` has no destination size in its ABI, so format into a
 * bounded scratch buffer and copy at most that many bytes plus the terminator.
 * Extensions size their destination from `pg_snprintf(NULL, 0, ...)`, which keeps
 * the copy within the caller's buffer while removing the unbounded `vsprintf`.
 */
#define PG_SPRINTF_CAP 8192

int pg_sprintf(char *buf, const char *fmt, ...) {
  char scratch[PG_SPRINTF_CAP];
  va_list ap;
  va_start(ap, fmt);
  int n = vsnprintf(scratch, sizeof(scratch), fmt, ap);
  va_end(ap);
  if (buf == NULL) {
    return n < 0 ? 0 : n;
  }
  if (n < 0) {
    buf[0] = '\0';
    return 0;
  }
  size_t copy_len = (size_t)n < sizeof(scratch) ? (size_t)n : sizeof(scratch) - 1;
  memcpy(buf, scratch, copy_len);
  buf[copy_len] = '\0';
  return n;
}

int pg_snprintf(char *buf, size_t size, const char *fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  int n = format_va(buf, size, fmt, ap);
  va_end(ap);
  return n;
}

typedef struct {
  uintptr_t *elems;
  int nelems;
  uint32_t elmtype;
  int16_t elmlen;
  bool elmbyval;
  uint8_t elmalign;
} ConstructArrayReq;

typedef struct {
  uintptr_t *elems;
  bool *nulls;
  int ndims;
  int *dims;
  int *lbs;
  uint32_t elmtype;
  int16_t elmlen;
  bool elmbyval;
  uint8_t elmalign;
} ConstructMdArrayReq;

typedef struct {
  void *array;
  uint32_t elmtype;
  int16_t elmlen;
  bool elmbyval;
  uint8_t elmalign;
  uintptr_t **elemsp;
  bool **nullsp;
  int *nelemsp;
} DeconstructArrayReq;

typedef struct {
  int kind;
  const char *name;
  const char *short_desc;
  void *value_addr;
  int64_t int_boot;
  double real_boot;
  const char *str_boot;
  bool bool_boot;
  int64_t int_min;
  int64_t int_max;
  double real_min;
  double real_max;
} DefineCustomGucReq;

extern void *anydb_abi_construct_array(const ConstructArrayReq *req);
extern void *anydb_abi_construct_md_array(const ConstructMdArrayReq *req);
extern void anydb_abi_deconstruct_array(const DeconstructArrayReq *req);
extern uintptr_t anydb_abi_direct_call_n(pg_v1_fn fn, uint32_t collation, const uintptr_t *args, size_t nargs);
extern uintptr_t anydb_abi_flinfo_call_n(void *flinfo, uint32_t collation, const uintptr_t *args, size_t nargs);
extern void anydb_abi_define_custom_guc(const DefineCustomGucReq *req);

void *construct_array(
  uintptr_t *elems, int nelems, uint32_t elmtype,
  int16_t elmlen, bool elmbyval, uint8_t elmalign
) {
  ConstructArrayReq req = { elems, nelems, elmtype, elmlen, elmbyval, elmalign };
  return anydb_abi_construct_array(&req);
}

void *construct_md_array(
  uintptr_t *elems, bool *nulls, int ndims, int *dims, int *lbs,
  uint32_t elmtype, int16_t elmlen, bool elmbyval, uint8_t elmalign
) {
  ConstructMdArrayReq req = { elems, nulls, ndims, dims, lbs, elmtype, elmlen, elmbyval, elmalign };
  return anydb_abi_construct_md_array(&req);
}

void deconstruct_array(
  void *array, uint32_t elmtype, int16_t elmlen, bool elmbyval, uint8_t elmalign,
  uintptr_t **elemsp, bool **nullsp, int *nelemsp
) {
  DeconstructArrayReq req = { array, elmtype, elmlen, elmbyval, elmalign, elemsp, nullsp, nelemsp };
  anydb_abi_deconstruct_array(&req);
}

uintptr_t DirectFunctionCall5Coll(
  pg_v1_fn func, uint32_t collation,
  uintptr_t a1, uintptr_t a2, uintptr_t a3, uintptr_t a4, uintptr_t a5
) {
  uintptr_t args[5] = { a1, a2, a3, a4, a5 };
  return anydb_abi_direct_call_n(func, collation, args, 5);
}

uintptr_t DirectFunctionCall6Coll(
  pg_v1_fn func, uint32_t collation,
  uintptr_t a1, uintptr_t a2, uintptr_t a3, uintptr_t a4, uintptr_t a5, uintptr_t a6
) {
  uintptr_t args[6] = { a1, a2, a3, a4, a5, a6 };
  return anydb_abi_direct_call_n(func, collation, args, 6);
}

uintptr_t FunctionCall5Coll(
  void *flinfo, uint32_t collation,
  uintptr_t a1, uintptr_t a2, uintptr_t a3, uintptr_t a4, uintptr_t a5
) {
  uintptr_t args[5] = { a1, a2, a3, a4, a5 };
  return anydb_abi_flinfo_call_n(flinfo, collation, args, 5);
}

uintptr_t FunctionCall6Coll(
  void *flinfo, uint32_t collation,
  uintptr_t a1, uintptr_t a2, uintptr_t a3, uintptr_t a4, uintptr_t a5, uintptr_t a6
) {
  uintptr_t args[6] = { a1, a2, a3, a4, a5, a6 };
  return anydb_abi_flinfo_call_n(flinfo, collation, args, 6);
}

void DefineCustomIntVariable(
  const char *name, const char *short_desc, const char *long_desc,
  int *valueAddr, int bootValue, int minValue, int maxValue,
  int context, int flags, void *check_hook, void *assign_hook, void *show_hook
) {
  (void)long_desc; (void)context; (void)flags;
  (void)check_hook; (void)assign_hook; (void)show_hook;
  DefineCustomGucReq req = {
    0, name, short_desc, valueAddr, (int64_t)bootValue, 0.0, NULL, false,
    (int64_t)minValue, (int64_t)maxValue, 0.0, 0.0
  };
  anydb_abi_define_custom_guc(&req);
}

void DefineCustomRealVariable(
  const char *name, const char *short_desc, const char *long_desc,
  double *valueAddr, double bootValue, double minValue, double maxValue,
  int context, int flags, void *check_hook, void *assign_hook, void *show_hook
) {
  (void)long_desc; (void)context; (void)flags;
  (void)check_hook; (void)assign_hook; (void)show_hook;
  DefineCustomGucReq req = {
    1, name, short_desc, valueAddr, 0, bootValue, NULL, false,
    0, 0, minValue, maxValue
  };
  anydb_abi_define_custom_guc(&req);
}

void DefineCustomBoolVariable(
  const char *name, const char *short_desc, const char *long_desc,
  bool *valueAddr, bool bootValue,
  int context, int flags, void *check_hook, void *assign_hook, void *show_hook
) {
  (void)long_desc; (void)context; (void)flags;
  (void)check_hook; (void)assign_hook; (void)show_hook;
  DefineCustomGucReq req = {
    2, name, short_desc, valueAddr, 0, 0.0, NULL, bootValue,
    0, 0, 0.0, 0.0
  };
  anydb_abi_define_custom_guc(&req);
}

void DefineCustomStringVariable(
  const char *name, const char *short_desc, const char *long_desc,
  char **valueAddr, const char *bootValue,
  int context, int flags, void *check_hook, void *assign_hook, void *show_hook
) {
  (void)long_desc; (void)context; (void)flags;
  (void)check_hook; (void)assign_hook; (void)show_hook;
  DefineCustomGucReq req = {
    3, name, short_desc, valueAddr, 0, 0.0, bootValue, false,
    0, 0, 0.0, 0.0
  };
  anydb_abi_define_custom_guc(&req);
}

void DefineCustomEnumVariable(
  const char *name, const char *short_desc, const char *long_desc,
  int *valueAddr, int bootValue, const void *options,
  int context, int flags, void *check_hook, void *assign_hook, void *show_hook
) {
  (void)long_desc; (void)options; (void)context; (void)flags;
  (void)check_hook; (void)assign_hook; (void)show_hook;
  DefineCustomGucReq req = {
    4, name, short_desc, valueAddr, (int64_t)bootValue, 0.0, NULL, false,
    0, 0, 0.0, 0.0
  };
  anydb_abi_define_custom_guc(&req);
}

/*
 * PostgreSQL 19 core symbols required to load upstream `pg_stat_statements`.
 *
 * The AnyDB host is single-core and owns no shared-memory segment, so the
 * shmem/hash/LWLock entry points exist as inert but ABI-shaped functions.
 * The module's `_PG_init` returns early because
 * `process_shared_preload_libraries_in_progress` is false, and its SQL entry
 * points raise the upstream "must be loaded via shared_preload_libraries"
 * error before touching any of the inert helpers.
 */

#include <fcntl.h>
#include <time.h>
#include <unistd.h>

void *post_parse_analyze_hook = NULL;
void *planner_hook = NULL;
void *ExecutorRun_hook = NULL;
void *ExecutorFinish_hook = NULL;
uint32_t MyDatabaseId = 1;
int ParallelWorkerNumber = -1;
bool process_shared_preload_libraries_in_progress = false;
bool timing_tsc_enabled = false;
double ticks_per_ns_scaled = 1.0;
uint64_t max_ticks_no_overflow = 0x7fffffffffffffffULL;
_Alignas(8) unsigned char pgBufferUsage[1024];
_Alignas(8) unsigned char pgWalUsage[512];

FILE *AllocateFile(const char *name, const char *mode) { return fopen(name, mode); }
int FreeFile(FILE *file) { return file != NULL ? fclose(file) : 0; }
int OpenTransientFile(const char *name, int flags) {
  /* PostgreSQL passes an open(2) mode only when O_CREAT is set. */
  if ((flags & O_CREAT) != 0) {
    return open(name, flags, 0600);
  }
  return open(name, flags);
}
int CloseTransientFile(int fd) { return close(fd); }
int durable_rename(const char *oldfile, const char *newfile, int elevel) {
  (void) elevel;
  return rename(oldfile, newfile) == 0 ? 0 : -1;
}

const char *CleanQuerytext(const char *query, int *location, int *len) {
  (void) location;
  if (len != NULL) {
    *len = query != NULL ? (int) strlen(query) : 0;
  }
  return query;
}

/* LocationLen *ComputeConstantLengths(const JumbleState *, const char *, int query_loc) */
void *ComputeConstantLengths(const void *jstate, const char *query, int query_loc) {
  (void) jstate;
  (void) query;
  (void) query_loc;
  return NULL;
}

void EnableQueryId(void) {}
int errcode_for_file_access(void) {
  /* ERRCODE_DISK_FULL-adjacent generic I/O failure: SQLSTATE 58030. */
  return (('5' - '0') & 0x3F) | (((('8' - '0') & 0x3F)) << 6) |
         (((('0' - '0') & 0x3F)) << 12) | (((('3' - '0') & 0x3F)) << 18) |
         (((('0' - '0') & 0x3F)) << 24);
}

int64_t GetCurrentTimestamp(void) {
  struct timespec ts;
  if (clock_gettime(CLOCK_REALTIME, &ts) != 0) {
    return 0;
  }
  int64_t usecs = (int64_t) ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
  return usecs - INT64_C(946684800) * 1000000;
}

int GetDatabaseEncoding(void) { return 6; /* PG_UTF8 */ }
uint32_t GetUserId(void) { return 10; }
bool has_privs_of_role(uint32_t member, uint32_t role) {
  (void) member;
  (void) role;
  return true;
}

int64_t hash_get_num_entries(void *hash) { (void) hash; return 0; }
void *hash_search(void *hash, const void *key, int action, bool *found) {
  (void) hash;
  (void) key;
  (void) action;
  if (found != NULL) {
    *found = false;
  }
  return NULL;
}
void hash_seq_init(void *status, void *hash) { (void) status; (void) hash; }
void *hash_seq_search(void *status) { (void) status; return NULL; }
void hash_seq_term(void *status) { (void) status; }

uintptr_t HeapTupleHeaderGetDatum(void *tuple) { return (uintptr_t) tuple; }

typedef struct {
  char *data;
  int len;
  int maxlen;
  int cursor;
} AnyStringInfo;

extern void *palloc(size_t size);

void initStringInfoExt(AnyStringInfo *str, int size) {
  if (str == NULL) {
    return;
  }
  if (size <= 0) {
    size = 1024;
  }
  str->data = (char *) palloc((size_t) size);
  if (str->data != NULL) {
    str->data[0] = '\0';
  }
  str->len = 0;
  str->maxlen = size;
  str->cursor = 0;
}

bool LWLockAcquire(void *lock, int mode) { (void) lock; (void) mode; return true; }
void LWLockInitialize(void *lock, int tranche_id) { (void) lock; (void) tranche_id; }
int LWLockNewTrancheId(void) { return 1; }
void LWLockRelease(void *lock) { (void) lock; }

uintptr_t numeric_in(void *fcinfo) { (void) fcinfo; return 0; }

void on_shmem_exit(void (*callback)(int, uintptr_t), uintptr_t arg) {
  (void) callback;
  (void) arg;
}

char *pg_any_to_server(const char *s, int len, int encoding) {
  (void) len;
  (void) encoding;
  return (char *) s;
}

void pg_re_throw(void) { anydb_abi_longjmp(); }
void RegisterShmemCallbacks(const void *callbacks) { (void) callbacks; }
void ShmemRequestHashWithOpts(const void *options) { (void) options; }
void ShmemRequestStructWithOpts(const void *options) { (void) options; }

int s_lock(volatile char *lock, const char *file, int line, const char *func) {
  (void) lock;
  (void) file;
  (void) line;
  (void) func;
  return 0;
}

/* PG 19 executor entry points take (QueryDesc *, ...) rather than a FunctionCallInfo. */
void standard_ExecutorStart(void *query_desc, int eflags) {
  (void) query_desc;
  (void) eflags;
}
void standard_ExecutorRun(void *query_desc, int direction, uint64_t count) {
  (void) query_desc;
  (void) direction;
  (void) count;
}
void standard_ExecutorFinish(void *query_desc) { (void) query_desc; }
void standard_ExecutorEnd(void *query_desc) { (void) query_desc; }

void *standard_planner(void *parse, const char *query_string, int cursor_options,
                       void *bound_params, void *es) {
  (void) parse;
  (void) query_string;
  (void) cursor_options;
  (void) bound_params;
  (void) es;
  return NULL;
}

void standard_ProcessUtility(void *pstmt, const char *query_string, bool read_only_tree,
                             int context, void *params, void *query_env,
                             void *dest, void *qc) {
  (void) pstmt;
  (void) query_string;
  (void) read_only_tree;
  (void) context;
  (void) params;
  (void) query_env;
  (void) dest;
  (void) qc;
}

void BufferUsageAccumDiff(void *dst, const void *add, const void *sub) {
  (void) dst;
  (void) add;
  (void) sub;
}
void WalUsageAccumDiff(void *dst, const void *add, const void *sub) {
  (void) dst;
  (void) add;
  (void) sub;
}
