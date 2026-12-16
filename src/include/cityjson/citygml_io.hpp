#pragma once

#ifdef CITYJSON_HAS_CITYGML

#include "cityjson/citygml_ffi.h"
#include "duckdb.hpp"

#include <string>

namespace duckdb {
namespace cityjson {

/**
 * The file callbacks rust/citygml-ffi reads through, on DuckDB's FileSystem.
 *
 * A callback may not throw across the language boundary, so a failure is kept
 * here and the callback reports it by its return value. The caller of the
 * library function then asks TakeError() for what happened.
 */
class CityGMLFileAccess {
public:
	explicit CityGMLFileAccess(ClientContext &context);

	//! The callbacks, bound to this object. Valid for as long as it is.
	citygml_io Callbacks();

	//! Forget a failure, before a library call whose failures are to be reported.
	void ClearError();
	//! What the last failed callback said, or an empty string.
	std::string TakeError();

private:
	static void *Open(void *ctx, const char *path);
	static int64_t Read(void *ctx, void *file, uint8_t *buf, size_t len);
	static void Close(void *ctx, void *file);

	ClientContext &context_;
	std::string error_;
};

//! Take ownership of a string the library returned.
std::string TakeCityGMLString(char *text);

} // namespace cityjson
} // namespace duckdb

#endif // CITYJSON_HAS_CITYGML
