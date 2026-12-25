#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef uint32_t Oid;
typedef uintptr_t Datum;

#define PG_VERSION_NUM 190000
#define FUNC_MAX_ARGS 100
#define INDEX_MAX_KEYS 32
#define NAMEDATALEN 64
#define FLOAT8PASSBYVAL 1
#define INT4OID 23
#define TEXTOID 25
#define ERROR_LEVEL 21
#define SPI_ERROR_CONNECT (-1)

#define MAKE_SQLSTATE(c1, c2, c3, c4, c5) \
  ((((c1) - '0') & 0x3F) | ((((c2) - '0') & 0x3F) << 6) | \
   ((((c3) - '0') & 0x3F) << 12) | ((((c4) - '0') & 0x3F) << 18) | \
   ((((c5) - '0') & 0x3F) << 24))

typedef struct {
  int version;
  int funcmaxargs;
  int indexmaxkeys;
  int namedatalen;
  int float8byval;
  char abi_extra[32];
} Pg_abi_values;

typedef struct {
  int len;
  Pg_abi_values abi_fields;
  const char *name;
  const char *version;
} Pg_magic_struct;

typedef struct {
  int api_version;
} Pg_finfo_record;

typedef struct {
  Datum value;
  bool isnull;
} NullableDatum;

typedef struct {
  void *fn_addr;
  Oid fn_oid;
  short fn_nargs;
  bool fn_strict;
  bool fn_retset;
  unsigned char fn_stats;
  void *fn_extra;
  void *fn_mcxt;
  void *fn_expr;
} FmgrInfo;

typedef struct {
  FmgrInfo *flinfo;
  void *context;
  void *resultinfo;
  Oid fncollation;
  bool isnull;
  short nargs;
  NullableDatum args[100];
} FunctionCallInfoBaseData;

typedef FunctionCallInfoBaseData *FunctionCallInfo;

typedef struct {
  char *data;
  int len;
  int maxlen;
  int cursor;
} StringInfoData;
typedef StringInfoData *StringInfo;

typedef struct {
  uint64_t call_cntr;
  uint64_t max_calls;
  void *user_fctx;
  void *attinmeta;
  void *multi_call_memory_ctx;
  void *tuple_desc;
} FuncCallContext;

typedef struct {
  void *tupdesc;
  void **vals;
  uint64_t numvals;
} SPITupleTable;

/* Imported from anydb_pg_abi host binary via -Wl,--export-dynamic. */
extern void *palloc(size_t size);
extern void *palloc0(size_t size);
extern void *text_to_cstring(const void *t);
extern void *cstring_to_text_with_len(const char *s, int len);
extern void initStringInfo(StringInfo str);
extern void appendStringInfo(StringInfo str, const char *fmt, ...);
extern void *construct_array_builtin(Datum *elems, int nelems, Oid elmtype);
extern void *construct_md_array(
  Datum *elems, bool *nulls, int ndims, int *dims, int *lbs,
  Oid elmtype, int elmlen, bool elmbyval, char elmalign
);
extern void deconstruct_array_builtin(void *array, Oid elmtype, Datum **elemsp, bool **nullsp, int *nelemsp);
extern bool errstart(int elevel, const char *domain);
extern int errcode(int sqlerrcode);
extern int errmsg(const char *fmt, ...);
extern void errfinish(const char *filename, int lineno, const char *funcname);
extern void DefineCustomIntVariable(
  const char *name, const char *short_desc, const char *long_desc,
  int *valueAddr, int bootValue, int minValue, int maxValue,
  int context, int flags, void *check_hook, void *assign_hook, void *show_hook
);
extern FuncCallContext *init_MultiFuncCall(FunctionCallInfo fcinfo);
extern FuncCallContext *per_MultiFuncCall(FunctionCallInfo fcinfo);
extern void end_MultiFuncCall(FunctionCallInfo fcinfo, FuncCallContext *funcctx);
extern int SPI_connect(void);
extern int SPI_finish(void);
extern int SPI_execute(const char *src, bool read_only, int64_t count);
extern char *SPI_getvalue(void *tuple, void *tupdesc, int fnumber);
extern void SPI_freetuptable(SPITupleTable *tuptable);
extern int set_config_option(const char *name, const char *value, int context, int source, int action, bool change_val, int elevel, bool is_reload);
extern const char *GetConfigOptionByName(const char *name, const char **varname_out, bool missing_ok);
extern uint64_t SPI_processed;
extern SPITupleTable *SPI_tuptable;
extern void *CurrentMemoryContext;
extern volatile int InterruptPending;
extern void ProcessInterrupts(void);
extern void check_stack_depth(void);

/* PostgreSQL 19 semantics: only poll when InterruptPending is set. */
#define CHECK_FOR_INTERRUPTS() \
  do { \
    if (InterruptPending) { \
      ProcessInterrupts(); \
    } \
  } while (0)
extern void *AllocSetContextCreateInternal(
  void *parent, const char *name, size_t min_context_size,
  size_t init_block_size, size_t max_block_size
);
extern void *MemoryContextAlloc(void *context, size_t size);
extern void *MemoryContextAllocZero(void *context, size_t size);
extern void MemoryContextReset(void *context);
extern void MemoryContextDelete(void *context);
extern size_t GetMemoryChunkSpace(void *pointer);

static int demo_multiplier = 1;
static char *demo_label = "demo";

const Pg_magic_struct *Pg_magic_func(void) {
  static const Pg_magic_struct magic = {
    .len = (int)sizeof(Pg_magic_struct),
    .abi_fields = {
      PG_VERSION_NUM / 100,
      FUNC_MAX_ARGS,
      INDEX_MAX_KEYS,
      NAMEDATALEN,
      FLOAT8PASSBYVAL,
      "PostgreSQL"
    },
    .name = "c_ext_fixture",
    .version = "1.0"
  };
  return &magic;
}

extern void DefineCustomStringVariable(
  const char *name, const char *short_desc, const char *long_desc,
  char **valueAddr, const char *bootValue,
  int context, int flags, void *check_hook, void *assign_hook, void *show_hook
);

void _PG_init(void) {
  DefineCustomIntVariable(
    "c_ext_fixture.multiplier",
    "Multiplier applied by add_mul()",
    NULL,
    &demo_multiplier,
    10,
    1,
    1000,
    0,
    0,
    NULL,
    NULL,
    NULL
  );
  DefineCustomStringVariable(
    "c_ext_fixture.label",
    "Label used by GUC store tests",
    NULL,
    &demo_label,
    "demo",
    0,
    0,
    NULL,
    NULL,
    NULL
  );
#ifdef FAIL_INIT_FIXTURE
  DefineCustomIntVariable(
    "rv57.fail_guc",
    "Fail init GUC",
    NULL,
    &demo_multiplier,
    7,
    0,
    100,
    0,
    0,
    NULL,
    NULL,
    NULL
  );
  if (errstart(ERROR_LEVEL, NULL)) {
    errmsg("intentional _PG_init failure");
    errfinish(__FILE__, __LINE__, __func__);
  }
#endif
}

#define EXPORT_V1(fn) \
  const Pg_finfo_record *pg_finfo_##fn(void) { \
    static const Pg_finfo_record rec = { 1 }; \
    return &rec; \
  }

EXPORT_V1(add_mul)
Datum add_mul(FunctionCallInfo fcinfo) {
  int32_t a = (int32_t)fcinfo->args[0].value;
  int32_t b = (int32_t)fcinfo->args[1].value;
  return (Datum)(int64_t)((a + b) * demo_multiplier);
}

EXPORT_V1(fmt_greeting)
Datum fmt_greeting(FunctionCallInfo fcinfo) {
  char *name = (char *)text_to_cstring((const void *)fcinfo->args[0].value);
  StringInfoData buf;
  initStringInfo(&buf);
  appendStringInfo(&buf, "hello, %s (mult=%d)!", name, demo_multiplier);
  return (Datum)cstring_to_text_with_len(buf.data, buf.len);
}

EXPORT_V1(sum_int4_array)
Datum sum_int4_array(FunctionCallInfo fcinfo) {
  void *arr = (void *)fcinfo->args[0].value;
  Datum *elems = NULL;
  bool *nulls = NULL;
  int n = 0;
  deconstruct_array_builtin(arr, INT4OID, &elems, &nulls, &n);
  int32_t sum = 0;
  for (int i = 0; i < n; i++) {
    if (!nulls[i]) {
      sum += (int32_t)elems[i];
    }
  }
  return (Datum)(int64_t)sum;
}

EXPORT_V1(make_int4_array)
Datum make_int4_array(FunctionCallInfo fcinfo) {
  int32_t count = (int32_t)fcinfo->args[0].value;
  if (count <= 0) {
    return (Datum)construct_array_builtin(NULL, 0, INT4OID);
  }
  Datum *elems = (Datum *)palloc(sizeof(Datum) * (size_t)count);
  bool *nulls = (bool *)palloc0(sizeof(bool) * (size_t)count);
  for (int32_t i = 0; i < count; i++) {
    elems[i] = (Datum)(int64_t)((i + 1) * 10);
  }
  return (Datum)construct_array_builtin(elems, count, INT4OID);
}

EXPORT_V1(fail_with_code)
Datum fail_with_code(FunctionCallInfo fcinfo) {
  char *msg = (char *)text_to_cstring((const void *)fcinfo->args[0].value);
  if (errstart(ERROR_LEVEL, NULL)) {
    errcode(MAKE_SQLSTATE('2', '2', '0', '2', '3'));
    errmsg("bad fixture input: %s", msg);
    errfinish(__FILE__, __LINE__, __func__);
  }
  return 0;
}

EXPORT_V1(gen_squares)
Datum gen_squares(FunctionCallInfo fcinfo) {
  FuncCallContext *funcctx;
  if (fcinfo->flinfo->fn_extra == NULL) {
    funcctx = init_MultiFuncCall(fcinfo);
    funcctx->max_calls = (uint64_t)(int32_t)fcinfo->args[0].value;
  }
  funcctx = per_MultiFuncCall(fcinfo);
  if (funcctx->call_cntr < funcctx->max_calls) {
    int32_t n = (int32_t)(funcctx->call_cntr + 1);
    funcctx->call_cntr++;
    return (Datum)(int64_t)(n * n);
  }
  end_MultiFuncCall(fcinfo, funcctx);
  fcinfo->isnull = true;
  return 0;
}

EXPORT_V1(memctx_roundtrip)
Datum memctx_roundtrip(FunctionCallInfo fcinfo) {
  int32_t size = (int32_t)fcinfo->args[0].value;
  if (size <= 0) {
    size = 64;
  }
  void *ctx = AllocSetContextCreateInternal(
    CurrentMemoryContext, "fixture_memctx", 1024, 1024, 8192
  );
  if (ctx == NULL) {
    return 0;
  }
  unsigned char *raw = (unsigned char *)MemoryContextAlloc(ctx, (size_t)size);
  unsigned char *zeroed = (unsigned char *)MemoryContextAllocZero(ctx, (size_t)size);
  if (raw == NULL || zeroed == NULL) {
    MemoryContextDelete(ctx);
    return 0;
  }
  for (int32_t i = 0; i < size; i++) {
    raw[i] = (unsigned char)(i & 0xFF);
  }
  size_t chunk_space = GetMemoryChunkSpace(raw);
  int zero_ok = zeroed[0] == 0 && zeroed[size - 1] == 0;
  MemoryContextReset(ctx);
  unsigned char *after_reset = (unsigned char *)MemoryContextAlloc(ctx, (size_t)size);
  int reset_ok = after_reset != NULL;
  MemoryContextDelete(ctx);
  if (!reset_ok || !zero_ok || chunk_space < (size_t)size) {
    return 0;
  }
  return (Datum)(int64_t)1;
}

EXPORT_V1(alloc_overflow)
Datum alloc_overflow(FunctionCallInfo fcinfo) {
  (void)fcinfo;
  /* One byte past PostgreSQL's MaxAllocSize forces errstart/errfinish + siglongjmp. */
  void *ptr = palloc((size_t)0x40000000);
  return (Datum)(ptr != NULL);
}

EXPORT_V1(spi_eval_int)
Datum spi_eval_int(FunctionCallInfo fcinfo) {
  char *sql = (char *)text_to_cstring((const void *)fcinfo->args[0].value);
  if (SPI_connect() < 0) {
    if (errstart(ERROR_LEVEL, NULL)) {
      errmsg("SPI_connect failed");
      errfinish(__FILE__, __LINE__, __func__);
    }
  }
  int rc = SPI_execute(sql, true, 1);
  if (rc < 0 || SPI_processed == 0 || SPI_tuptable == NULL) {
    SPI_finish();
    fcinfo->isnull = true;
    return 0;
  }
  char *val_str = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
  int32_t out = val_str ? (int32_t)strtol(val_str, NULL, 10) : 0;
  SPI_finish();
  return (Datum)(int64_t)out;
}

EXPORT_V1(set_multiplier)
Datum set_multiplier(FunctionCallInfo fcinfo) {
  int32_t value = (int32_t)fcinfo->args[0].value;
  char buf[16];
  snprintf(buf, sizeof(buf), "%d", value);
  int rc = set_config_option("c_ext_fixture.multiplier", buf, 0, 0, 0, true, 0, false);
  return (Datum)(int64_t)rc;
}

EXPORT_V1(spi_free_tuptable_clears)
Datum spi_free_tuptable_clears(FunctionCallInfo fcinfo) {
  (void)fcinfo;
  if (SPI_connect() < 0) {
    return (Datum)(int64_t)0;
  }
  int rc = SPI_execute("SELECT count(*) FROM items", true, 1);
  if (rc < 0 || SPI_tuptable == NULL) {
    SPI_finish();
    return (Datum)(int64_t)0;
  }
  /* PostgreSQL clears the published pointer so a second free is a no-op. */
  SPI_freetuptable(SPI_tuptable);
  int cleared = SPI_tuptable == NULL;
  SPI_finish();
  return (Datum)(int64_t)cleared;
}

EXPORT_V1(check_interrupts_probe)
Datum check_interrupts_probe(FunctionCallInfo fcinfo) {
  (void)fcinfo;
  CHECK_FOR_INTERRUPTS();
  return (Datum)(int64_t)1;
}

EXPORT_V1(process_interrupts_probe)
Datum process_interrupts_probe(FunctionCallInfo fcinfo) {
  (void)fcinfo;
  ProcessInterrupts();
  return (Datum)(int64_t)1;
}

EXPORT_V1(interrupt_pending_probe)
Datum interrupt_pending_probe(FunctionCallInfo fcinfo) {
  (void)fcinfo;
  return (Datum)(int64_t)(InterruptPending != 0);
}

/*
 * Recurses with a 64 KiB volatile frame until `check_stack_depth()` raises.
 * The depth guard only bounds a broken host so the fixture returns instead of
 * overflowing the real stack.
 */
static int recurse_stack(int depth) {
  volatile char pad[65536];
  pad[0] = (char)depth;
  check_stack_depth();
  if (depth >= 64) {
    return 0;
  }
  return recurse_stack(depth + 1) + (int)pad[0];
}

EXPORT_V1(stack_depth_probe)
Datum stack_depth_probe(FunctionCallInfo fcinfo) {
  (void)fcinfo;
  return (Datum)(int64_t)recurse_stack(0);
}

EXPORT_V1(stack_depth_ok)
Datum stack_depth_ok(FunctionCallInfo fcinfo) {
  (void)fcinfo;
  check_stack_depth();
  return (Datum)(int64_t)1;
}

EXPORT_V1(guc_label_len)
Datum guc_label_len(FunctionCallInfo fcinfo) {
  (void)fcinfo;
  const char *value = GetConfigOptionByName("c_ext_fixture.label", NULL, false);
  return (Datum)(int64_t)(value != NULL ? (int64_t)strlen(value) : -1);
}

EXPORT_V1(spi_status)
Datum spi_status(FunctionCallInfo fcinfo) {
  char *sql = (char *)text_to_cstring((const void *)fcinfo->args[0].value);
  if (SPI_connect() < 0) {
    return (Datum)(int64_t)SPI_ERROR_CONNECT;
  }
  int rc = SPI_execute(sql, true, 1);
  SPI_finish();
  return (Datum)(int64_t)rc;
}
