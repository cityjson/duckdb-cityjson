#pragma once

#include "cityjson/cityjson_types.hpp"
#include "cityjson/json_utils.hpp"
#include "duckdb/common/file_system.hpp"
#include <string>
#include <vector>
#include <functional>
#include <map>
#include <array>
#include <optional>

namespace duckdb {
namespace cityjson {

/**
 * Consolidated metadata for CityJSON write operations
 */
struct CityJSONWriteMetadata {
	std::string version = "2.0";
	std::optional<std::string> crs;
	std::optional<Transform> transform;
	//! True when `transform` is the writer's default rather than one the caller or
	//! the source supplied. FlatCityBuf then takes its translate from the data,
	//! because its vertices are 32-bit.
	bool transform_is_default = false;
	std::optional<std::string> title;
	std::optional<std::string> identifier;
	std::optional<std::string> reference_date;
	std::optional<GeographicalExtent> geographical_extent;
	std::optional<PointOfContact> point_of_contact;
	//! The document's `extensions` member, keyed by extension name. Written by the
	//! CityJSON and CityJSONSeq writers; the FlatCityBuf header is left without it.
	std::optional<json> extensions;
	//! The document's `geometry-templates` (`templates` + raw-double
	//! `vertices-templates`), texture UVs inline. CityJSON and CityJSONSeq only.
	std::optional<json> geometry_templates;
};

/**
 * Utilities for writing CityJSON and CityJSONSeq files
 */
class CityJSONWriter {
public:
	/**
	 * Write a complete CityJSON file (.city.json)
	 *
	 * @param fs FileSystem the output is written through
	 * @param file_path Output path
	 * @param metadata Write metadata (version, CRS, transform, title, etc.)
	 * @param feature_objects Map of feature_id -> [(city_object_id, city_object_json)]
	 * @param feature_order Ordered feature IDs
	 */
	static void WriteCityJSON(FileSystem &fs, const std::string &file_path, const CityJSONWriteMetadata &metadata,
	                          const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects,
	                          const std::vector<std::string> &feature_order,
	                          const std::optional<json> &appearance = std::nullopt);

	/**
	 * Write a CityJSONSeq file (.city.jsonl)
	 * Line 1: metadata header
	 * Line 2+: one CityJSONFeature per line with per-feature vertex pool
	 *
	 * @param fs FileSystem the output is written through
	 * @param file_path Output path
	 * @param metadata Write metadata (version, CRS, transform, title, etc.)
	 * @param feature_objects Map of feature_id -> [(city_object_id, city_object_json)]
	 * @param feature_order Ordered feature IDs
	 */
	static void
	WriteCityJSONSeq(FileSystem &fs, const std::string &file_path, const CityJSONWriteMetadata &metadata,
	                 const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects,
	                 const std::vector<std::string> &feature_order,
	                 const std::optional<json> &appearance_header = std::nullopt,
	                 const std::map<std::string, json> &appearance_by_feature = {});

	/**
	 * The lines of a CityJSONSeq file, handed to `line` one at a time without
	 * their line ending: the metadata header, then one CityJSONFeature per
	 * feature. WriteCityJSONSeq writes them to a file; the CityGML writer feeds
	 * them to the library that serialises CityGML.
	 */
	static void EmitCityJSONSeq(const CityJSONWriteMetadata &metadata,
	                            const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects,
	                            const std::vector<std::string> &feature_order,
	                            const std::optional<json> &appearance_header,
	                            const std::map<std::string, json> &appearance_by_feature,
	                            const std::function<void(const std::string &)> &line);

#ifdef CITYJSON_HAS_FCB
	/**
	 * Write a FlatCityBuf file (.fcb)
	 * Uses the FCB writer API to produce a cloud-optimized binary format.
	 * Internally builds CityJSONSeq-style JSON (metadata header + per-feature JSON)
	 * and feeds it to the FCB writer.
	 *
	 * @param fs FileSystem the output is written through
	 * @param file_path Output path
	 * @param metadata Write metadata (version, CRS, transform, title, etc.)
	 * @param feature_objects Map of feature_id -> [(city_object_id, city_object_json)]
	 * @param feature_order Ordered feature IDs
	 * @param attr_index_columns Attribute column names to give a B+tree index
	 * @param branching_factor B+tree branching factor applied to every indexed column
	 * @param index_node_size R-tree node size
	 * @param declared_attr_columns Every attribute column of the source relation.
	 *        The header schema is otherwise derived from observed JSON values via
	 *        fcb::add_attributes, whose guess_type cannot type a null -- and the
	 *        COPY sink omits null attributes from the JSON entirely, so a column
	 *        that is null in every object is invisible to that derivation and
	 *        vanishes from the file. The relation's column list is the authority
	 *        on which attributes exist; this restores the six all-null columns a
	 *        74-column 3DBAG source otherwise loses on the way into FCB.
	 * @param appearance_header The source's header-level appearance block, carried
	 *        verbatim onto the FCB metadata line `fcb::FcbWriter` is constructed
	 *        from -- `fcb::writer::geom_encoder` reads a geometry's own
	 *        `material`/`texture` straight off the standard CityJSON JSON shape
	 *        `apply_appearance` already produces, exactly as `to_fcb_header` reads
	 *        `appearance` off this metadata line.
	 * @param appearance_by_feature Each feature's own appearance block, keyed by
	 *        feature id, re-attached with a freshly rebuilt `vertices-texture` pool
	 *        exactly as WriteCityJSONSeq does (BuildAppearanceBlock).
	 */
	static void WriteFlatCityBuf(FileSystem &fs, const std::string &file_path, const CityJSONWriteMetadata &metadata,
	                             std::map<std::string, std::vector<std::pair<std::string, json>>> feature_objects,
	                             const std::vector<std::string> &feature_order,
	                             const std::vector<std::string> &attr_index_columns = {},
	                             std::optional<uint16_t> branching_factor = std::nullopt,
	                             std::optional<uint16_t> index_node_size = std::nullopt,
	                             const std::vector<std::string> &declared_attr_columns = {},
	                             const std::optional<json> &appearance_header = std::nullopt,
	                             const std::map<std::string, json> &appearance_by_feature = {});
#endif

private:
	/**
	 * Build the metadata JSON object from write metadata
	 */
	static json BuildMetadataJson(const CityJSONWriteMetadata &metadata);

	/**
	 * Build a vertex pool from geometry boundaries, replacing coordinates with indices
	 * Returns the vertex pool and modifies the CityObject JSON in-place
	 */
	static std::vector<std::array<int64_t, 3>> BuildVertexPool(std::vector<std::pair<std::string, json>> &objects,
	                                                           const std::optional<Transform> &transform);

	/**
	 * Rebuild the `vertices-texture` pool from the inline [u, v] pairs
	 * `CityJSONCopyToSink::apply_appearance` left in every geometry's `texture`
	 * object, rewriting each ring's pairs to indices into it in-place. One call's
	 * worth of `objects` shares one pool: per feature for WriteCityJSONSeq, or the
	 * whole document for WriteCityJSON.
	 */
	static std::vector<std::array<double, 2>> BuildTexturePool(std::vector<std::pair<std::string, json>> &objects);

	/**
	 * Build the appearance block for one scope of objects (a whole document, or one
	 * CityJSONSeq/FlatCityBuf feature): `source_appearance`'s `materials`/`textures`
	 * arrays verbatim, with `vertices-texture` replaced by a pool rebuilt via
	 * BuildTexturePool (mutating `objects`' texture cells in place) -- or erased if
	 * nothing in this scope references a texture. nullopt when there is neither a
	 * source definition nor anything to rebuild.
	 */
	static std::optional<json> BuildAppearanceBlock(const std::optional<json> &source_appearance,
	                                                std::vector<std::pair<std::string, json>> &objects);
};

} // namespace cityjson
} // namespace duckdb
