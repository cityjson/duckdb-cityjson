#pragma once

#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {
namespace cityjson {

/**
 * Register the CityGML functions. Built only with CITYJSON_HAS_CITYGML.
 */
void RegisterCityGMLFunctions(ExtensionLoader &loader);

} // namespace cityjson
} // namespace duckdb
