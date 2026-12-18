#include "cityjson/cityjson_writer.hpp"
#include "cityjson/file_output.hpp"
#ifdef CITYJSON_HAS_FCB
#include <fcb/writer/attribute.hpp>
#include <fcb/writer/fcb_writer.hpp>
#endif
#include <cmath>
#include <cstdint>
#include <cstring>
#include <map>
#include <algorithm>
#include <utility>

namespace duckdb {
namespace cityjson {

// json is already a typedef in duckdb::cityjson namespace via json_utils.hpp

// ============================================================
// QuantiseVertex (file-local helper)
// ============================================================

static std::array<int64_t, 3> QuantiseVertex(const std::array<double, 3> &coord, const Transform &transform) {
	return {static_cast<int64_t>(std::round((coord[0] - transform.translate[0]) / transform.scale[0])),
	        static_cast<int64_t>(std::round((coord[1] - transform.translate[1]) / transform.scale[1])),
	        static_cast<int64_t>(std::round((coord[2] - transform.translate[2]) / transform.scale[2]))};
}

// ============================================================
// CollectAndReplaceVertices - recursive helper
// ============================================================

// Recursively walk boundaries and collect/replace vertex coordinates with indices
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
static void CollectAndReplaceVertices(json &boundaries,
                                      std::map<std::tuple<int64_t, int64_t, int64_t>, size_t> &vertex_map,
                                      std::vector<std::array<int64_t, 3>> &vertex_pool,
                                      const std::optional<Transform> &transform, int depth) {
	if (!boundaries.is_array()) {
		return;
	}

	// At depth 0, each element is a vertex index (integer) or coordinate array [x,y,z]
	if (depth == 0) {
		for (auto &elem : boundaries) {
			if (elem.is_number_integer()) {
				// Already an index - leave as is
				continue;
			}
			if (elem.is_array() && elem.size() == 3 && elem[0].is_number() && elem[1].is_number() &&
			    elem[2].is_number()) {
				// This is a coordinate [x, y, z]
				std::array<double, 3> coord = {elem[0].get<double>(), elem[1].get<double>(), elem[2].get<double>()};

				std::array<int64_t, 3> quantised;
				if (transform.has_value()) {
					quantised = QuantiseVertex(coord, transform.value());
				} else {
					// No transform: store as-is (rounded to int)
					quantised = {static_cast<int64_t>(std::round(coord[0])), static_cast<int64_t>(std::round(coord[1])),
					             static_cast<int64_t>(std::round(coord[2]))};
				}

				auto key = std::make_tuple(quantised[0], quantised[1], quantised[2]);
				auto it = vertex_map.find(key);
				size_t idx;
				if (it != vertex_map.end()) {
					idx = it->second;
				} else {
					idx = vertex_pool.size();
					vertex_pool.push_back(quantised);
					vertex_map[key] = idx;
				}

				// Replace the coordinate array with the index
				elem = static_cast<int64_t>(idx);
			}
		}
	} else {
		for (auto &child : boundaries) {
			// Check if this child is actually a coordinate array [x,y,z] that we should
			// process at this level rather than recursing into. This handles the case where
			// WKB-decoded boundaries have [x,y,z] coordinate arrays where integer indices
			// would normally be, which adds one nesting level.
			if (depth == 1 && child.is_array() && child.size() == 3 && child[0].is_number() && !child[0].is_array()) {
				// This looks like a coordinate [x,y,z], not a sub-array to recurse into
				// Process it as if we're at depth 0
				std::array<double, 3> coord = {child[0].get<double>(), child[1].get<double>(), child[2].get<double>()};

				std::array<int64_t, 3> quantised;
				if (transform.has_value()) {
					quantised = QuantiseVertex(coord, transform.value());
				} else {
					quantised = {static_cast<int64_t>(std::round(coord[0])), static_cast<int64_t>(std::round(coord[1])),
					             static_cast<int64_t>(std::round(coord[2]))};
				}

				auto key = std::make_tuple(quantised[0], quantised[1], quantised[2]);
				auto it = vertex_map.find(key);
				size_t idx;
				if (it != vertex_map.end()) {
					idx = it->second;
				} else {
					idx = vertex_pool.size();
					vertex_pool.push_back(quantised);
					vertex_map[key] = idx;
				}

				child = static_cast<int64_t>(idx);
			} else {
				CollectAndReplaceVertices(child, vertex_map, vertex_pool, transform, depth - 1);
			}
		}
	}
}

// Determine nesting depth of geometry boundaries based on geometry type
static int GetBoundaryDepth(const std::string &geom_type) {
	// A GeometryInstance's boundaries are its one reference-point vertex.
	if (geom_type == "MultiPoint" || geom_type == "GeometryInstance") {
		return 1;
	}
	if (geom_type == "MultiLineString") {
		return 2;
	}
	if (geom_type == "MultiSurface" || geom_type == "CompositeSurface") {
		return 3;
	}
	if (geom_type == "Solid") {
		return 4;
	}
	if (geom_type == "MultiSolid" || geom_type == "CompositeSolid") {
		return 5;
	}
	return 3; // default
}

// ============================================================
// BuildVertexPool
// ============================================================

std::vector<std::array<int64_t, 3>> CityJSONWriter::BuildVertexPool(std::vector<std::pair<std::string, json>> &objects,
                                                                    const std::optional<Transform> &transform) {
	std::map<std::tuple<int64_t, int64_t, int64_t>, size_t> vertex_map;
	std::vector<std::array<int64_t, 3>> vertex_pool;

	for (auto &[obj_id, obj_json] : objects) {
		if (!obj_json.contains("geometry") || !obj_json["geometry"].is_array()) {
			continue;
		}

		for (auto &geom : obj_json["geometry"]) {
			if (!geom.contains("boundaries") || !geom["boundaries"].is_array()) {
				continue;
			}

			std::string geom_type = geom.value("type", "MultiSurface");
			int depth = GetBoundaryDepth(geom_type);
			CollectAndReplaceVertices(geom["boundaries"], vertex_map, vertex_pool, transform, depth);
		}
	}

	// An address `location` is a MultiPoint into the same pool.
	for (auto &[obj_id, obj_json] : objects) {
		auto address = obj_json.find("address");
		if (address == obj_json.end() || !address->is_array()) {
			continue;
		}
		for (auto &entry : *address) {
			if (entry.is_object() && entry.contains("location") && entry["location"].is_object() &&
			    entry["location"].contains("boundaries")) {
				CollectAndReplaceVertices(entry["location"]["boundaries"], vertex_map, vertex_pool, transform,
				                          GetBoundaryDepth("MultiPoint"));
			}
		}
	}

	return vertex_pool;
}

// ============================================================
// BuildTexturePool
// ============================================================

// Number of array levels a texture theme's `values` nests above face level, mirroring
// exactly the branches `RenestValues` (copy_function.cpp) applies when it re-nests the
// flat cell: Solid gets one shell level, MultiSolid/CompositeSolid a solid level and a
// shell level, everything else (MultiSurface, CompositeSurface, and any other type --
// RenestValues' own fallthrough) stays flat, i.e. `values[i]` is already a face.
static int TextureNestingDepth(const std::string &type) {
	if (type == "Solid") {
		return 1;
	}
	if (type == "MultiSolid" || type == "CompositeSolid") {
		return 2;
	}
	return 0;
}

// Rewrite one texture theme's nested `values` in place, recursing `depth` array levels
// (TextureNestingDepth) before treating each element as a face: a face is a list of
// rings, each ring either `[null]` (bare -- nothing to intern) or `[id, [u, v], ...]`.
// Every `[u, v]` pair is interned into `pool` by exact bitwise equality of both
// components, in first-use order, and rewritten to its index in place.
static void InternTextureValues(json &values, int depth, std::map<std::pair<uint64_t, uint64_t>, size_t> &index,
                                std::vector<std::array<double, 2>> &pool) {
	if (!values.is_array()) {
		return;
	}
	if (depth > 0) {
		for (auto &child : values) {
			InternTextureValues(child, depth - 1, index, pool);
		}
		return;
	}
	for (auto &face : values) {
		if (!face.is_array()) {
			continue;
		}
		for (auto &ring : face) {
			if (!ring.is_array() || ring.empty() || !ring[0].is_number_integer()) {
				continue; // a bare ring: no id, nothing to intern
			}
			for (size_t k = 1; k < ring.size(); k++) {
				auto &pair = ring[k];
				if (!pair.is_array() || pair.size() < 2 || !pair[0].is_number() || !pair[1].is_number()) {
					continue;
				}
				double u = pair[0].get<double>();
				double v = pair[1].get<double>();
				uint64_t bits_u;
				uint64_t bits_v;
				std::memcpy(&bits_u, &u, sizeof(bits_u));
				std::memcpy(&bits_v, &v, sizeof(bits_v));
				auto key = std::make_pair(bits_u, bits_v);
				auto found = index.find(key);
				size_t idx;
				if (found != index.end()) {
					idx = found->second;
				} else {
					idx = pool.size();
					pool.push_back({u, v});
					index.emplace(key, idx);
				}
				pair = static_cast<int64_t>(idx);
			}
		}
	}
}

std::vector<std::array<double, 2>>
CityJSONWriter::BuildTexturePool(std::vector<std::pair<std::string, json>> &objects) {
	std::map<std::pair<uint64_t, uint64_t>, size_t> index;
	std::vector<std::array<double, 2>> pool;

	for (auto &[obj_id, obj_json] : objects) {
		if (!obj_json.contains("geometry") || !obj_json["geometry"].is_array()) {
			continue;
		}
		for (auto &geom : obj_json["geometry"]) {
			auto tex_it = geom.find("texture");
			if (tex_it == geom.end() || !tex_it->is_object()) {
				continue;
			}
			const int depth = TextureNestingDepth(geom.value("type", ""));
			for (auto &entry : tex_it->items()) {
				auto &theme_json = entry.value();
				if (!theme_json.is_object()) {
					continue;
				}
				auto values_it = theme_json.find("values");
				if (values_it == theme_json.end()) {
					continue;
				}
				InternTextureValues(*values_it, depth, index, pool);
			}
		}
	}
	return pool;
}

// Build the appearance block for one scope of objects (a whole document, or one
// CityJSONSeq/FlatCityBuf feature): the source's own `materials`/`textures` arrays
// verbatim (their local ids line up with what this scope's geometry refs use), with
// `vertices-texture` replaced by a pool freshly rebuilt from the inline [u, v] pairs
// `apply_appearance` left in `objects` (`BuildTexturePool`/`InternTextureValues`,
// mutating `objects` in place) -- or erased if nothing in this scope actually
// references a texture, since a stale source pool would otherwise survive unused.
// nullopt when there is neither a source definition nor anything to rebuild, so a
// caller skips the key entirely rather than writing an empty object. One call site
// used by `WriteCityJSON`, `WriteCityJSONSeq` and `WriteFlatCityBuf` alike.
std::optional<json> CityJSONWriter::BuildAppearanceBlock(const std::optional<json> &source_appearance,
                                                         std::vector<std::pair<std::string, json>> &objects) {
	auto texture_pool = BuildTexturePool(objects);
	bool has_definitions = source_appearance.has_value() && !source_appearance->empty();
	if (!has_definitions && texture_pool.empty()) {
		return std::nullopt;
	}
	json app = has_definitions ? source_appearance.value() : json::object();
	if (!texture_pool.empty()) {
		json vt = json::array();
		for (const auto &uv : texture_pool) {
			vt.push_back(json::array({uv[0], uv[1]}));
		}
		app["vertices-texture"] = std::move(vt);
	} else {
		app.erase("vertices-texture");
	}
	if (app.empty()) {
		return std::nullopt;
	}
	return app;
}

// ============================================================
// BuildMetadataJson
// ============================================================

json CityJSONWriter::BuildMetadataJson(const CityJSONWriteMetadata &metadata) {
	json meta = json::object();

	if (metadata.crs.has_value()) {
		meta["referenceSystem"] = metadata.crs.value();
	}
	if (metadata.title.has_value()) {
		meta["title"] = metadata.title.value();
	}
	if (metadata.identifier.has_value()) {
		meta["identifier"] = metadata.identifier.value();
	}
	if (metadata.reference_date.has_value()) {
		meta["referenceDate"] = metadata.reference_date.value();
	}
	if (metadata.geographical_extent.has_value()) {
		meta["geographicalExtent"] = metadata.geographical_extent->ToJson();
	}
	if (metadata.point_of_contact.has_value()) {
		meta["pointOfContact"] = metadata.point_of_contact->ToJson();
	}

	return meta;
}

// ============================================================
// WriteCityJSON
// ============================================================

void CityJSONWriter::WriteCityJSON(
    FileSystem &fs, const std::string &file_path, const CityJSONWriteMetadata &metadata,
    const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects,
    const std::vector<std::string> &feature_order, const std::optional<json> &appearance) {
	// Build the root CityJSON object
	json root;
	root["type"] = "CityJSON";
	root["version"] = metadata.version;

	// Metadata
	auto meta_json = BuildMetadataJson(metadata);
	if (!meta_json.empty()) {
		root["metadata"] = meta_json;
	}

	// Every extension a document's `+` names belong to must be declared, and a
	// source's empty member stays a member.
	if (metadata.extensions.has_value()) {
		root["extensions"] = metadata.extensions.value();
	}

	// Transform
	if (metadata.transform.has_value()) {
		root["transform"] = json::object();
		root["transform"]["scale"] =
		    json::array({metadata.transform->scale[0], metadata.transform->scale[1], metadata.transform->scale[2]});
		root["transform"]["translate"] = json::array(
		    {metadata.transform->translate[0], metadata.transform->translate[1], metadata.transform->translate[2]});
	}

	// Collect all city objects for vertex pool building
	std::vector<std::pair<std::string, json>> all_objects;
	for (const auto &fid : feature_order) {
		auto it = feature_objects.find(fid);
		if (it == feature_objects.end()) {
			continue;
		}
		for (const auto &[obj_id, obj_json] : it->second) {
			all_objects.emplace_back(obj_id, obj_json);
		}
	}

	// Build global vertex pool (replaces coordinates with indices in-place)
	auto vertex_pool = BuildVertexPool(all_objects, metadata.transform);

	// Definitions for the per-geometry material/texture refs. A whole-document
	// CityJSON has exactly one block, so unlike the Seq path there is nothing to
	// key by feature. `materials`/`textures` come verbatim from the source;
	// `vertices-texture` is rebuilt fresh from what this document's geometry
	// actually references (BuildAppearanceBlock, which also mutates `all_objects`'
	// texture cells in place -- inline [u, v] pairs become pool indices).
	// The templates' texture UVs, inline like an object's, go into the same pool: a
	// template indexes the document's one `vertices-texture`. Interned through a
	// placeholder object appended after the vertex pool was built, since template
	// vertices are `vertices-templates`, never `vertices`.
	const bool has_templates = metadata.geometry_templates.has_value();
	if (has_templates) {
		// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
		all_objects.emplace_back(std::string(),
		                         json {{"geometry", metadata.geometry_templates->value("templates", json::array())}});
	}
	if (auto app = BuildAppearanceBlock(appearance, all_objects)) {
		root["appearance"] = std::move(app.value());
	}
	if (has_templates) {
		// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
		json templates = *metadata.geometry_templates;
		templates["templates"] = std::move(all_objects.back().second["geometry"]);
		all_objects.pop_back();
		root["geometry-templates"] = std::move(templates);
	}

	root["CityObjects"] = json::object();
	for (const auto &[obj_id, obj_json] : all_objects) {
		root["CityObjects"][obj_id] = obj_json;
	}

	// Vertices
	root["vertices"] = json::array();
	for (const auto &v : vertex_pool) {
		root["vertices"].push_back(json::array({v[0], v[1], v[2]}));
	}

	FileOutput out(fs, file_path);
	out.Stream() << root.dump();
	out.Close();
}

// ============================================================
// WriteCityJSONSeq
// ============================================================

void CityJSONWriter::EmitCityJSONSeq(
    const CityJSONWriteMetadata &metadata,
    const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects,
    const std::vector<std::string> &feature_order, const std::optional<json> &appearance_header,
    const std::map<std::string, json> &appearance_by_feature, const std::function<void(const std::string &)> &line) {
	// Line 1: metadata header
	json header;
	header["type"] = "CityJSON";
	header["version"] = metadata.version;
	header["CityObjects"] = json::object();
	header["vertices"] = json::array();

	auto meta_json = BuildMetadataJson(metadata);
	if (!meta_json.empty()) {
		header["metadata"] = meta_json;
	}

	// Every extension a document's `+` names belong to must be declared, and a
	// source's empty member stays a member.
	if (metadata.extensions.has_value()) {
		header["extensions"] = metadata.extensions.value();
	}

	if (metadata.transform.has_value()) {
		header["transform"] = json::object();
		header["transform"]["scale"] =
		    json::array({metadata.transform->scale[0], metadata.transform->scale[1], metadata.transform->scale[2]});
		header["transform"]["translate"] = json::array(
		    {metadata.transform->translate[0], metadata.transform->translate[1], metadata.transform->translate[2]});
	}

	// The material/texture definitions the per-geometry refs index into. Without
	// them the refs dangle and the output is invalid CityJSON.
	if (metadata.geometry_templates.has_value()) {
		// The header's appearance serves the templates: its `vertices-texture` is rebuilt
		// from their inline UVs, exactly as a feature's is from its own geometry.
		// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
		json templates = *metadata.geometry_templates;
		std::vector<std::pair<std::string, json>> holder;
		holder.emplace_back(std::string(), json {{"geometry", templates.value("templates", json::array())}});
		if (auto app = BuildAppearanceBlock(appearance_header, holder)) {
			header["appearance"] = std::move(app.value());
		}
		templates["templates"] = std::move(holder.back().second["geometry"]);
		header["geometry-templates"] = std::move(templates);
	} else if (appearance_header.has_value() && !appearance_header->empty()) {
		header["appearance"] = appearance_header.value();
	}

	line(header.dump());

	// Line 2+: one CityJSONFeature per feature_id, with per-feature vertex pool
	for (const auto &fid : feature_order) {
		auto it = feature_objects.find(fid);
		if (it == feature_objects.end()) {
			continue;
		}

		// Copy objects for this feature (we'll modify them for vertex pool building)
		auto feature_objs = it->second;

		// Build per-feature vertex pool
		auto vertex_pool = BuildVertexPool(feature_objs, metadata.transform);

		// This feature's own appearance block, built (and `feature_objs`' texture
		// cells rewritten from inline [u, v] pairs to pool indices) BEFORE the
		// CityObjects copy below, or the copy would carry the pre-rewrite pairs to
		// the file untouched. Its refs are LOCAL indices, so it is re-emitted onto
		// the feature it came from and never merged with another feature's --
		// merging would preserve every count while silently re-pointing every
		// reference. `materials`/`textures` come verbatim from the source;
		// `vertices-texture` is rebuilt fresh from exactly what this feature's own
		// geometry references.
		auto appearance_it = appearance_by_feature.find(fid);
		std::optional<json> source_appearance =
		    appearance_it != appearance_by_feature.end() ? std::optional<json>(appearance_it->second) : std::nullopt;
		auto feature_appearance = BuildAppearanceBlock(source_appearance, feature_objs);

		// Build CityJSONFeature line
		json feature;
		feature["type"] = "CityJSONFeature";
		feature["id"] = fid;
		feature["CityObjects"] = json::object();
		for (const auto &[obj_id, obj_json] : feature_objs) {
			feature["CityObjects"][obj_id] = obj_json;
		}
		// Re-bound in the `if` itself (rather than testing `feature_appearance`
		// directly): clang-tidy's optional-narrowing only tracks a `.value()` back to
		// a truthiness check made in the same `if (auto x = ...)` condition.
		if (auto app = std::move(feature_appearance)) {
			feature["appearance"] = std::move(app.value());
		}

		feature["vertices"] = json::array();
		for (const auto &v : vertex_pool) {
			feature["vertices"].push_back(json::array({v[0], v[1], v[2]}));
		}

		line(feature.dump());
	}
}

void CityJSONWriter::WriteCityJSONSeq(
    FileSystem &fs, const std::string &file_path, const CityJSONWriteMetadata &metadata,
    const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects,
    const std::vector<std::string> &feature_order, const std::optional<json> &appearance_header,
    const std::map<std::string, json> &appearance_by_feature) {
	FileOutput output(fs, file_path);
	auto &out = output.Stream();
	EmitCityJSONSeq(metadata, feature_objects, feature_order, appearance_header, appearance_by_feature,
	                [&out](const std::string &text) { out << text << "\n"; });
	output.Close();
}

// ============================================================
// WriteFlatCityBuf
// ============================================================

#ifdef CITYJSON_HAS_FCB

namespace {

// Lowers `corner` to the coordinates under `boundaries`, read at the nesting depth
// CollectAndReplaceVertices reads them at.
void LowerToCoordinates(const json &boundaries, int depth, std::optional<std::array<double, 3>> &corner) {
	if (!boundaries.is_array()) {
		return;
	}
	for (const auto &child : boundaries) {
		const bool is_coordinate = child.is_array() && child.size() == 3 && child[0].is_number() &&
		                           child[1].is_number() && child[2].is_number();
		if (depth <= 1 && is_coordinate) {
			const std::array<double, 3> coord = {child[0].get<double>(), child[1].get<double>(),
			                                     child[2].get<double>()};
			if (!corner.has_value()) {
				corner = coord;
			} else {
				auto &lowest = corner.value();
				for (size_t axis = 0; axis < 3; axis++) {
					lowest[axis] = std::min(lowest[axis], coord[axis]);
				}
			}
		} else if (depth > 0) {
			LowerToCoordinates(child, depth - 1, corner);
		}
	}
}

// The lowest x, y and z over every geometry and address location still holding
// coordinates, or nothing when there is no vertex.
std::optional<std::array<double, 3>>
MinimumCorner(const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects) {
	std::optional<std::array<double, 3>> corner;
	for (const auto &feature : feature_objects) {
		for (const auto &object : feature.second) {
			const json &obj_json = object.second;
			auto geometry = obj_json.find("geometry");
			if (geometry != obj_json.end() && geometry->is_array()) {
				for (const auto &geom : *geometry) {
					auto boundaries = geom.find("boundaries");
					if (boundaries != geom.end()) {
						LowerToCoordinates(*boundaries, GetBoundaryDepth(geom.value("type", "MultiSurface")), corner);
					}
				}
			}
			auto address = obj_json.find("address");
			if (address == obj_json.end() || !address->is_array()) {
				continue;
			}
			for (const auto &entry : *address) {
				if (entry.is_object() && entry.contains("location") && entry["location"].is_object() &&
				    entry["location"].contains("boundaries")) {
					LowerToCoordinates(entry["location"]["boundaries"], GetBoundaryDepth("MultiPoint"), corner);
				}
			}
		}
	}
	return corner;
}

// Mirrors upstream's write_cityjson.cpp example: everything on a semantic surface
// besides type/parent/children is an indexable "other" attribute.
nlohmann::ordered_json SemanticSurfaceOtherMembers(const nlohmann::ordered_json &surface) {
	nlohmann::ordered_json other = nlohmann::ordered_json::object();
	for (const auto &[key, val] : surface.items()) {
		if (key != "type" && key != "parent" && key != "children") {
			other[key] = val;
		}
	}
	return other;
}

} // namespace

void CityJSONWriter::WriteFlatCityBuf(FileSystem &fs, const std::string &file_path,
                                      const CityJSONWriteMetadata &metadata,
                                      std::map<std::string, std::vector<std::pair<std::string, json>>> feature_objects,
                                      const std::vector<std::string> &feature_order,
                                      const std::vector<std::string> &attr_index_columns,
                                      std::optional<uint16_t> branching_factor, std::optional<uint16_t> index_node_size,
                                      const std::vector<std::string> &declared_attr_columns,
                                      const std::optional<json> &appearance_header,
                                      const std::map<std::string, json> &appearance_by_feature) {
	// Build the metadata header (same shape as CityJSONSeq's line 1).
	json header;
	header["type"] = "CityJSON";
	header["version"] = metadata.version;
	header["CityObjects"] = json::object();
	header["vertices"] = json::array();

	auto meta_json = BuildMetadataJson(metadata);
	if (!meta_json.empty()) {
		header["metadata"] = meta_json;
	}

	// The material/texture definitions the per-geometry refs index into -- carried
	// verbatim, same as WriteCityJSONSeq's header line. `fcb::writer::header_serializer`
	// (`to_fcb_header`) reads `appearance` straight off this metadata line, exactly
	// as it reads `type`/`version`/`transform`/`metadata`.
	if (appearance_header.has_value() && !appearance_header->empty()) {
		header["appearance"] = appearance_header.value();
	}

	// FcbWriter needs a transform to quantize/dequantize vertices -- identity if none given.
	// A FlatCityBuf vertex is 32-bit, so a default transform takes its translate from
	// the data: at 1 mm, a zero translate reaches only 2 147 km from the origin, which
	// most projected northings exceed.
	Transform transform = metadata.transform.value_or(Transform({1.0, 1.0, 1.0}, {0.0, 0.0, 0.0}));
	if (metadata.transform_is_default) {
		if (auto corner = MinimumCorner(feature_objects)) {
			transform.translate = {std::floor(corner.value()[0]), std::floor(corner.value()[1]),
			                       std::floor(corner.value()[2])};
		}
	}
	header["transform"] = json::object();
	header["transform"]["scale"] = json::array({transform.scale[0], transform.scale[1], transform.scale[2]});
	header["transform"]["translate"] =
	    json::array({transform.translate[0], transform.translate[1], transform.translate[2]});

	// Build each feature's per-feature vertex pool exactly like WriteCityJSONSeq does,
	// and convert both header and features to nlohmann::ordered_json -- the concrete
	// type fcb::add_attributes/FcbWriter require. Since feature_objects' values are
	// plain (map-ordered, i.e. alphabetical) nlohmann::json, converting via dump()+
	// parse() yields alphabetical column-index assignment -- deterministic and
	// correctly self-consistent for round-tripping through our own reader/writer,
	// just not guaranteed byte-identical to what the upstream Rust CLI would produce
	// for the same input (which uses true document/insertion order). That's fine: we
	// don't need CLI byte-compatibility, only correct round-tripping.
	nlohmann::ordered_json ordered_header = nlohmann::ordered_json::parse(header.dump());

	std::vector<nlohmann::ordered_json> ordered_features;
	ordered_features.reserve(feature_order.size());
	for (const auto &fid : feature_order) {
		auto it = feature_objects.find(fid);
		if (it == feature_objects.end()) {
			continue;
		}
		auto &feature_objs = it->second;
		auto vertex_pool = BuildVertexPool(feature_objs, transform);

		json feature;
		feature["type"] = "CityJSONFeature";
		feature["id"] = fid;

		// This feature's own appearance block -- LOCAL indices, so re-attached to the
		// feature it came from, with `vertices-texture` rebuilt fresh exactly as
		// WriteCityJSONSeq does. `fcb::writer::geom_encoder` reads a geometry's own
		// `material`/`texture` off the standard CityJSON shape already in
		// `feature_objs`, so nothing else is needed to route it through.
		{
			auto appearance_it = appearance_by_feature.find(fid);
			std::optional<json> source_appearance = appearance_it != appearance_by_feature.end()
			                                            ? std::optional<json>(appearance_it->second)
			                                            : std::nullopt;
			if (auto app = BuildAppearanceBlock(source_appearance, feature_objs)) {
				feature["appearance"] = std::move(app.value());
			}
		}

		feature["CityObjects"] = json::object();
		for (const auto &[obj_id, obj_json] : feature_objs) {
			feature["CityObjects"][obj_id] = obj_json;
		}
		feature["vertices"] = json::array();
		for (const auto &v : vertex_pool) {
			feature["vertices"].push_back(json::array({v[0], v[1], v[2]}));
		}

		ordered_features.push_back(nlohmann::ordered_json::parse(feature.dump()));
	}

	// Pass 1: two-pass attribute schema scan, required before FcbWriter construction
	// because column numbering is assigned as names are first encountered.
	fcb::AttributeSchema attr_schema;
	fcb::AttributeSchema semantic_attr_schema;
	for (const auto &feature : ordered_features) {
		for (const auto &[obj_id, obj] : feature.at("CityObjects").items()) {
			if (auto attr_it = obj.find("attributes"); attr_it != obj.end()) {
				fcb::add_attributes(attr_schema, *attr_it);
			}
			auto geom_it = obj.find("geometry");
			if (geom_it == obj.end() || !geom_it->is_array()) {
				continue;
			}
			for (const auto &geometry : *geom_it) {
				auto sem_it = geometry.find("semantics");
				if (sem_it == geometry.end() || !sem_it->contains("surfaces")) {
					continue;
				}
				for (const auto &surface : sem_it->at("surfaces")) {
					auto other = SemanticSurfaceOtherMembers(surface);
					if (!other.empty()) {
						fcb::add_attributes(semantic_attr_schema, other);
					}
				}
			}
		}
	}
	// Pass 1b: declare attributes that never carry a value.
	//
	// fcb::add_attributes derives each column's type with guess_type, which cannot
	// type a JSON null. Worse, the COPY sink omits null attributes from the JSON
	// altogether, so an attribute that is null in EVERY object is not merely
	// untypeable here -- it is entirely invisible, and the column vanishes from the
	// file. The 3DBAG export has six such columns (eindregistratie,
	// tijdstipinactief, ...), which is why a 74-column CityJSONSeq source came back
	// as 68 columns through FlatCityBuf.
	//
	// The source relation's column list is the authority on which attributes exist,
	// so declare from that rather than from observed values. String is the only
	// honest type for a value we have never seen; the column carries no values
	// either way, so the declared type only affects how it reads back.
	std::uint16_t next_column_index = 0;
	for (const auto &entry : attr_schema) {
		next_column_index =
		    std::max<std::uint16_t>(next_column_index, static_cast<std::uint16_t>(entry.second.first + 1));
	}
	for (const auto &column_name : declared_attr_columns) {
		if (attr_schema.count(column_name) != 0) {
			continue;
		}
		attr_schema.emplace(column_name, std::make_pair(next_column_index++, ::ColumnType::String));
	}

	const bool has_semantic_attrs = !semantic_attr_schema.empty();

	fcb::FcbWriterOptions options;
	if (index_node_size.has_value()) {
		options.index_node_size = index_node_size.value();
	}
	for (const auto &col_name : attr_index_columns) {
		if (attr_schema.count(col_name) == 0) {
			// Requested column never appeared in any feature's attributes -- nothing
			// to index, not an error.
			continue;
		}
		options.attribute_indices.emplace_back(col_name, branching_factor);
	}

	fcb::FcbWriter writer(ordered_header, options, attr_schema,
	                      has_semantic_attrs ? std::optional(semantic_attr_schema) : std::nullopt);
	for (const auto &feature : ordered_features) {
		writer.add_feature(feature);
	}

	FileOutput out(fs, file_path);
	writer.write(out.Stream()); // streaming overload -- bounded memory, unlike write()'s vector return
	out.Close();
}

#endif // CITYJSON_HAS_FCB

} // namespace cityjson
} // namespace duckdb
