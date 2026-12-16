#pragma once

#ifdef CITYJSON_HAS_CITYGML

#include "cityjson/cityjson_writer.hpp"

#include <map>
#include <optional>
#include <string>

namespace duckdb {
namespace cityjson {

struct CityGMLWriteOptions {
	//! 2 for CityGML 2.0, 3 for CityGML 3.0.
	int32_t version = 2;
	//! The srsName of the document's envelope, instead of the one derived from
	//! the reference system.
	std::optional<std::string> srs_name;
	//! The namespace of an ADE, by the prefix its names carry, where the
	//! document's extensions do not state it.
	std::map<std::string, std::string> ade_xmlns;
	//! Where the schema of an ADE is, by its namespace: the document's
	//! xsi:schemaLocation for it.
	std::map<std::string, std::string> ade_schemas;
};

/**
 * Write a CityGML document (.gml).
 *
 * The features reach rust/citygml-ffi as the lines of a CityJSONSeq stream
 * (CityJSONWriter::EmitCityJSONSeq), and the bytes it serialises go to
 * `file_path` through `fs`.
 *
 * A `metadata` with no transform takes the step of the coordinates themselves:
 * per axis the coarsest power of ten, down to 1e-9, that every coordinate is a
 * multiple of.
 *
 * @return what the library reports of the document: `features` and `objects`
 *         (counts) and `losses`, an object of what the CityGML version could
 *         not hold, by kind, with how often.
 */
json WriteCityGML(FileSystem &fs, const std::string &file_path, const CityGMLWriteOptions &options,
                  const CityJSONWriteMetadata &metadata,
                  const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects,
                  const std::vector<std::string> &feature_order, const std::optional<json> &appearance_header,
                  const std::map<std::string, json> &appearance_by_feature);

} // namespace cityjson
} // namespace duckdb

#endif // CITYJSON_HAS_CITYGML
