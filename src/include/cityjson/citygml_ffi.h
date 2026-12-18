/* The C interface of rust/citygml-ffi, the Rust library that reads and writes
 * CityGML for this extension. Kept by hand in step with rust/citygml-ffi/src,
 * where each function is documented.
 *
 * What crosses is CityJSONSeq as text: a CityJSON header and one
 * CityJSONFeature at a time. The library opens no file: it reads through
 * citygml_io and writes through citygml_sink. A function that can fail returns
 * a status and sets *error to a message to free with citygml_ffi_string_free. */
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CITYGML_FFI_OK    0
#define CITYGML_FFI_ERROR (-1)
#define CITYGML_FFI_END   1

/* How the library reads a file. ctx and the callbacks must stay valid for as
 * long as the reader made from them. No callback may throw. */
typedef struct citygml_io {
	void *ctx;
	/* Open the file at path from its first byte; NULL when it cannot be opened. */
	void *(*open)(void *ctx, const char *path);
	/* Read up to len bytes: how many were read, 0 at the end, negative on failure. */
	int64_t (*read)(void *ctx, void *file, uint8_t *buf, size_t len);
	void (*close)(void *ctx, void *file);
} citygml_io;

/* Where the library writes a document. No callback may throw. */
typedef struct citygml_sink {
	void *ctx;
	/* Write all len bytes: 0 on success. */
	int32_t (*write)(void *ctx, const uint8_t *buf, size_t len);
} citygml_sink;

typedef struct citygml_reader citygml_reader;
typedef struct citygml_writer citygml_writer;

/* 2 for CityGML 2.0, 3 for 3.0, 0 for anything else. */
int32_t citygml_ffi_version(const uint8_t *data, size_t len);

void citygml_ffi_string_free(char *text);

int32_t citygml_ffi_reader_open(const citygml_io *io, const char *path, citygml_reader **reader, char **error);
int32_t citygml_ffi_reader_version(const citygml_reader *reader);
/* The CityJSON header, valid until the reader is closed. */
void citygml_ffi_reader_header(const citygml_reader *reader, const uint8_t **data, size_t *len);
int32_t citygml_ffi_reader_rewind(citygml_reader *reader, char **error);
/* CITYGML_FFI_OK with a feature valid until the next call, or CITYGML_FFI_END. */
int32_t citygml_ffi_reader_next(citygml_reader *reader, const uint8_t **data, size_t *len, char **error);
int32_t citygml_ffi_reader_report(const citygml_reader *reader, char **report, char **error);
void citygml_ffi_reader_close(citygml_reader *reader);

/* version: 2 or 3. options: a JSON object (srs_name, ade_xmlns, ade_schemas) or empty. */
int32_t citygml_ffi_writer_open(const citygml_sink *sink, int32_t version, const uint8_t *header, size_t header_len,
                                const uint8_t *options, size_t options_len, citygml_writer **writer, char **error);
int32_t citygml_ffi_writer_write(citygml_writer *writer, const uint8_t *feature, size_t len, char **error);
/* Ends the document and frees the writer, whether or not it succeeds. */
int32_t citygml_ffi_writer_finish(citygml_writer *writer, char **report, char **error);
void citygml_ffi_writer_abort(citygml_writer *writer);

#ifdef __cplusplus
}
#endif
