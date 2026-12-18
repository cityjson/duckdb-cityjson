#pragma once

#include "cityjson/copy_source_ref.hpp"

#include "cityjson/appearance_source.hpp"
#include "cityjson/cityjson_types.hpp"
#include "cityjson/cityparquet_extensions.hpp"
#include "cityjson/json_utils.hpp"
#include "duckdb.hpp"
#include "duckdb/function/copy_function.hpp"
#include <string>
#include <vector>
#include <map>
#include <unordered_map>
#include <mutex>
#include <optional>

namespace duckdb {

class ExtensionLoader;

namespace cityjson {

// ============================================================
// Column role detection for COPY TO
// ============================================================

enum class CopyColumnRole {
	Id,                 // CityObject ID
	FeatureId,          // Feature grouping key
	ObjectType,         // CityObject type
	Children,           // children array
	Parents,            // parents array
	ChildrenRoles,      // children_roles array
	GeometryWKB,        // geometry / geometry_lod* / geom_lod* (WKB blob)
	GeometryProperties, // geometry_properties / geometry_properties_lod* JSON
	Appearance,         // material_lod* / texture_lod* (per-LoD appearance, §11)
	Bbox,               // derived bounding box — recomputed on read, ignored on write
	Other,              // extension fields
	Address,            // reserved `address` column — written as the CityObject's `address` member
	ImplicitGeometry,   // reserved `implicit_geometry` column — written as a GeometryInstance
	Attribute           // everything else -> attributes map
};

CopyColumnRole DetectColumnRole(const std::string &name, const LogicalType &type);

// ============================================================
// Bind data for COPY TO
// ============================================================

//! The output format a COPY TO was bound with. One enum, not a boolean per format:
//! every dispatch site names the format it handles, and a new format cannot fall
//! through an `else` into the CityJSON writer.
enum class CopyFormat : uint8_t { CityJSON, CityJSONSeq, FlatCityBuf, Obj, Gltf, Glb, CityGML };

inline bool IsMeshFormat(CopyFormat format) {
	return format == CopyFormat::Obj || format == CopyFormat::Gltf || format == CopyFormat::Glb;
}

struct CityJSONCopyBindData : public FunctionData {
	std::string file_path;
	CopyFormat format = CopyFormat::CityJSON;

	// FlatCityBuf write-only options (COPY TO ... FORMAT flatcitybuf).
	std::vector<std::string> fcb_attr_index_columns; // parsed from attr_index, empty = none
	std::optional<uint16_t> fcb_branching_factor;
	std::optional<uint16_t> fcb_index_node_size;

	// CityGML write options (COPY TO ... FORMAT citygml).
	int32_t citygml_version = 2; // 2 = CityGML 2.0, 3 = CityGML 3.0
	std::optional<std::string> citygml_srs_name;
	std::map<std::string, std::string> citygml_ade_xmlns;   // prefix -> namespace
	std::map<std::string, std::string> citygml_ade_schemas; // namespace -> schema location
	bool citygml_strict = false;                            // fail when the CityGML version cannot hold something

	// Mesh write options (COPY TO ... FORMAT obj | gltf | glb).
	std::optional<std::string> mesh_lod; // normalised; nullopt = highest per object
	std::string mesh_origin = "auto";    // 'auto' | 'none' | 'x,y,z'
	bool obj_triangulate = false;
	int obj_precision = 17;
	bool gltf_attributes = false;
	// Sidecar-form appearance definitions; their presence declares the form (spec appearance).
	std::optional<std::string> materials_query;
	std::optional<std::string> textures_query;
	// Resolved at bind for mesh formats (from the queries, or the source's local blocks),
	// so a bad query fails before a single row is sunk -- as metadata_query does.
	std::optional<AppearanceSource> appearance_source;

	// Metadata (from options or metadata_query)
	std::string version = "2.0";
	std::optional<std::string> crs;
	std::optional<Transform> transform;
	//! True when `transform` is the 1 mm default, not one an option or the source gave.
	bool transform_is_default = false;
	std::optional<std::string> title;
	std::optional<std::string> identifier;
	std::optional<std::string> reference_date;
	std::optional<GeographicalExtent> geographical_extent;
	std::optional<PointOfContact> point_of_contact;

	// CityJSON Extensions (spec 06-extensions.mdx). `extension_declarations` is a
	// package's `city.extensions`, supplied through metadata_query's `extensions`
	// column: every name carrying a declared namespace prefix is written in CityJSON's
	// `+` form, and the document's `extensions` member is rebuilt from it. Without it,
	// `source_extensions` -- the discovered source's own `extensions` member -- is
	// carried across verbatim and no name is rewritten.
	std::vector<ExtensionDeclaration> extension_declarations;
	std::optional<json> source_extensions;
	// The name each column is written under: its own, or its `+` form when it carries
	// a declared namespace prefix. Parallel to column_names.
	std::vector<std::string> output_names;

	// The source file this COPY reads from, when it is statically discoverable.
	// COPY binds a relation, not a file, so file-level content -- the metadata
	// header (CRS above all) and the appearance definitions -- is otherwise out of
	// reach. Set from the parsed SELECT, or from the explicit metadata_from option.
	std::optional<CopySourceRef> source_ref;

	// Appearance definitions carried verbatim from the source.
	//
	// Only the per-geometry *references* (material_lod* / texture_lod*) are columns;
	// the definitions they index live in the source file's `appearance` object and
	// are reachable only through source_ref. Writing the refs without them -- which
	// is what happened until now -- emits indices into an array that does not exist,
	// i.e. invalid CityJSON that still passes a refs-only test.
	//
	// Kept as raw json rather than the parsed Appearance struct so that fields our
	// Material/Texture models do not know about survive untouched.
	//
	// In CityJSONSeq each feature carries its OWN block and its refs are local
	// indices into it, exactly as its boundary indices are local to its own vertex
	// pool. So blocks are kept per feature and re-emitted onto the matching output
	// feature; merging them into one array would keep every count identical while
	// silently re-pointing every reference.
	std::optional<json> source_appearance_header;
	std::map<std::string, json> source_appearance_by_feature;

	// The CityJSON family's sidecar-form definitions, from materials_query /
	// textures_query: every row in id order, as CityJSON `appearance` entries, and
	// each sidecar id's position there. The cells keep their sidecar ids through the
	// sink; finalize re-points them per output scope -- the document for CityJSON,
	// each feature for CityJSONSeq and FlatCityBuf.
	bool sidecar_definitions = false;
	json sidecar_materials = json::array();
	json sidecar_textures = json::array();
	std::map<int64_t, int64_t> sidecar_material_position;
	std::map<int64_t, int64_t> sidecar_texture_position;

	// The document's `geometry-templates` member, its texture rings' UV indices
	// resolved to inline [u, v] pairs so the writer can re-intern them into the pool it
	// writes. From `implicit_geometries_query` (the sidecar rows, one template each in
	// id order) or else the discovered source's own member. `templates_by_id` maps an
	// `implicit_geometry.id` to its template index for the former; for the latter the
	// id IS the index.
	std::optional<std::string> implicit_geometries_query;
	std::optional<json> geometry_templates;
	std::map<int64_t, int64_t> templates_by_id;
	size_t template_count = 0;
	bool templates_from_query = false;

	// Column mapping
	std::vector<std::string> column_names;
	std::vector<LogicalType> column_types;
	std::vector<CopyColumnRole> column_roles;

	// Index of key columns (-1 if not found)
	idx_t id_col = DConstants::INVALID_INDEX;
	idx_t feature_id_col = DConstants::INVALID_INDEX;
	idx_t object_type_col = DConstants::INVALID_INDEX;
	idx_t children_col = DConstants::INVALID_INDEX;
	idx_t parents_col = DConstants::INVALID_INDEX;
	idx_t children_roles_col = DConstants::INVALID_INDEX;
	idx_t geometry_col = DConstants::INVALID_INDEX;
	// `bbox` and `other`, for reconstructing each CityObject's geographicalExtent on
	// export: `other`'s geographicalExtent wins verbatim when present, else it falls
	// back to `bbox`, else the member is omitted (see CityJSONCopyToSink).
	idx_t bbox_col = DConstants::INVALID_INDEX;
	idx_t other_col = DConstants::INVALID_INDEX;
	idx_t address_col = DConstants::INVALID_INDEX;
	idx_t implicit_geometry_col = DConstants::INVALID_INDEX;
	// Legacy single properties column / fallback when a geometry column has no per-LOD
	// properties counterpart (e.g. the old geom_lod* layout).
	idx_t geometry_properties_col = DConstants::INVALID_INDEX;
	// Wide CityParquet layout: one properties column per LOD. Keyed by the properties
	// column name (e.g. "geometry_properties_lod2_2") so a geometry column can find its
	// matching properties without assuming a single shared column.
	std::unordered_map<std::string, idx_t> geometry_properties_by_name;
	// material_lod*/texture_lod* columns by name, for re-attaching appearance to
	// the matching geometry on export (§11).
	std::unordered_map<std::string, idx_t> appearance_by_name;

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other) const override;
};

// ============================================================
// Global state for COPY TO
// ============================================================

struct CityJSONCopyGlobalState : public GlobalFunctionData {
	std::mutex mutex;

	// The temp file path provided by DuckDB (DuckDB renames it to the final path after Finalize)
	std::string temp_file_path;

	// Accumulated CityObjects grouped by feature_id
	// feature_id -> [(city_object_id, CityObject json)]
	std::map<std::string, std::vector<std::pair<std::string, json>>> feature_objects;

	// All unique feature IDs in order
	std::vector<std::string> feature_order;
};

// ============================================================
// Local state for COPY TO
// ============================================================

struct CityJSONCopyLocalState : public LocalFunctionData {
	// Local buffer before combine
	std::map<std::string, std::vector<std::pair<std::string, json>>> local_objects;
	std::vector<std::string> local_feature_order;
};

// ============================================================
// Registration
// ============================================================

//! The COPY TO callbacks, shared by every format this extension writes -- the mesh
//! formats register themselves elsewhere (mesh_copy.hpp) over these same five.
unique_ptr<FunctionData> CityJSONCopyToBind(ClientContext &context, CopyFunctionBindInput &input,
                                            const vector<Identifier> &column_names,
                                            const vector<LogicalType> &sql_types);
unique_ptr<GlobalFunctionData> CityJSONCopyToInitGlobal(ClientContext &context, FunctionData &bind_data,
                                                        const string &file_path);
unique_ptr<LocalFunctionData> CityJSONCopyToInitLocal(ExecutionContext &context, FunctionData &bind_data);
void CityJSONCopyToSink(ExecutionContext &context, FunctionData &bind_data, GlobalFunctionData &gstate,
                        LocalFunctionData &lstate, DataChunk &input);
void CityJSONCopyToCombine(ExecutionContext &context, FunctionData &bind_data, GlobalFunctionData &gstate,
                           LocalFunctionData &lstate);
void CityJSONCopyToFinalize(ClientContext &context, FunctionData &bind_data, GlobalFunctionData &gstate);

//! An attribute cell as the CityJSON value it stands for: a JSON-typed cell parsed
//! (it holds JSON text), a LIST as an array, a timestamp as ISO 8601 in UTC, SQL NULL
//! as JSON null. COPY TO writes attributes through it; cityparquet_to_json encodes a
//! column with it when an insert or merge widens the column to JSON.
json AttributeValueToJson(const Value &val);

void RegisterCityJSONCopyFunction(ExtensionLoader &loader);
void RegisterCityJSONSeqCopyFunction(ExtensionLoader &loader);
#ifdef CITYJSON_HAS_CITYGML
void RegisterCityGMLCopyFunction(ExtensionLoader &loader);
#endif

#ifdef CITYJSON_HAS_FCB
void RegisterFlatCityBufCopyFunction(ExtensionLoader &loader);
#endif

} // namespace cityjson
} // namespace duckdb
