/* Shared-memory atomics and bulk copies for the v2 event runtime.
 *
 * Slots live in a Bigarray over an mmap shared by processes. OCaml pointers
 * never enter the region; only fixed-width integers and byte payloads do.
 * Builtins use C11 release/acquire ordering so the OCaml-side protocol can
 * publish a payload before its sequence and consume it after observing the
 * sequence. Alignment is checked because unaligned locked atomics are not
 * portable (and fault on some architectures). */

#include <caml/alloc.h>
#include <caml/bigarray.h>
#include <caml/fail.h>
#include <caml/memory.h>
#include <caml/mlvalues.h>

#include <stdint.h>
#include <string.h>
#include <time.h>

static char *checked_region(value vba, value voff, size_t len) {
  struct caml_ba_array *ba = Caml_ba_array_val(vba);
  intnat off = Long_val(voff);
  intnat dim = ba->dim[0];
  if (off < 0 || len > (size_t)(dim - off)) {
    caml_invalid_argument("runtime shared-memory access out of bounds");
  }
  return (char *)ba->data + off;
}

static uint64_t *checked_u64(value vba, value voff) {
  intnat off = Long_val(voff);
  if ((off & 7) != 0) {
    caml_invalid_argument("runtime shared-memory atomic access misaligned");
  }
  return (uint64_t *)checked_region(vba, voff, sizeof(uint64_t));
}

CAMLprim value dio_rt_atomic_load(value vba, value voff) {
  uint64_t v = __atomic_load_n(checked_u64(vba, voff), __ATOMIC_SEQ_CST);
  return caml_copy_int64((int64_t)v);
}

CAMLprim value dio_rt_atomic_load_acquire(value vba, value voff) {
  uint64_t v = __atomic_load_n(checked_u64(vba, voff), __ATOMIC_ACQUIRE);
  return caml_copy_int64((int64_t)v);
}

CAMLprim value dio_rt_atomic_store(value vba, value voff, value vv) {
  __atomic_store_n(checked_u64(vba, voff), (uint64_t)Int64_val(vv),
                   __ATOMIC_SEQ_CST);
  return Val_unit;
}

CAMLprim value dio_rt_atomic_store_release(value vba, value voff, value vv) {
  __atomic_store_n(checked_u64(vba, voff), (uint64_t)Int64_val(vv),
                   __ATOMIC_RELEASE);
  return Val_unit;
}

CAMLprim value dio_rt_atomic_cas(value vba, value voff, value vexp,
                                 value vdes) {
  uint64_t expected = (uint64_t)Int64_val(vexp);
  uint64_t desired = (uint64_t)Int64_val(vdes);
  int ok = __atomic_compare_exchange_n(checked_u64(vba, voff), &expected,
                                       desired, 0, __ATOMIC_ACQ_REL,
                                       __ATOMIC_ACQUIRE);
  return Val_bool(ok);
}

CAMLprim value dio_rt_atomic_fetch_add(value vba, value voff, value vdelta) {
  uint64_t old = __atomic_fetch_add(checked_u64(vba, voff),
                                    (uint64_t)Int64_val(vdelta),
                                    __ATOMIC_ACQ_REL);
  return caml_copy_int64((int64_t)old);
}

CAMLprim value dio_rt_atomic_fetch_sub(value vba, value voff, value vdelta) {
  uint64_t old = __atomic_fetch_sub(checked_u64(vba, voff),
                                    (uint64_t)Int64_val(vdelta),
                                    __ATOMIC_ACQ_REL);
  return caml_copy_int64((int64_t)old);
}

CAMLprim value dio_rt_atomic_exchange(value vba, value voff, value vv) {
  uint64_t old = __atomic_exchange_n(checked_u64(vba, voff),
                                     (uint64_t)Int64_val(vv),
                                     __ATOMIC_ACQ_REL);
  return caml_copy_int64((int64_t)old);
}

CAMLprim value dio_rt_atomic_fence(value unit) {
  (void)unit;
  __atomic_thread_fence(__ATOMIC_SEQ_CST);
  return Val_unit;
}

CAMLprim value dio_rt_copy_to(value vba, value voff, value vdata) {
  size_t len = caml_string_length(vdata);
  char *dst = checked_region(vba, voff, len);
  memcpy(dst, String_val(vdata), len);
  return Val_unit;
}

CAMLprim value dio_rt_monotonic_ns(value unit) {
  (void)unit;
  struct timespec ts;
  if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
    return caml_copy_int64(0);
  }
  int64_t ns = (int64_t)ts.tv_sec * 1000000000LL + (int64_t)ts.tv_nsec;
  return caml_copy_int64(ns);
}

CAMLprim value dio_rt_copy_from(value vba, value voff, value vlen) {
  CAMLparam1(vba);
  CAMLlocal1(out);
  size_t len = Long_val(vlen);
  char *src = checked_region(vba, voff, len);
  out = caml_alloc_string(len);
  memcpy(Bytes_val(out), src, len);
  CAMLreturn(out);
}
