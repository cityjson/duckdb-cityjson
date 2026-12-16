/* The C interface of rust/citygml-ffi, the Rust library that reads and writes
 * CityGML for this extension. Kept by hand in step with rust/citygml-ffi/src. */
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* The CityGML version of the document that starts with `len` bytes at `data`:
 * 2 for 2.0, 3 for 3.0, 0 when it is not CityGML of a version the library
 * reads. */
int32_t citygml_ffi_version(const uint8_t *data, size_t len);

#ifdef __cplusplus
}
#endif
