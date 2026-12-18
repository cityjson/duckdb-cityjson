#include "cityjson/cityparquet_merge.hpp"

#include "cityjson/function_docs.hpp"
#include "cityjson/cityparquet_package.hpp"
#include "cityjson/cityparquet_reconcile.hpp"
#include "cityjson/cityparquet_sql_common.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/pragma_function.hpp"
#include "duckdb/function/scalar_function.hpp"

#include <algorithm>
#include <map>

namespace duckdb {
namespace cityjson {

namespace {

bool HasColumn(const std::vector<ColumnInfo> &columns, const std::string &name) {
	return std::any_of(columns.begin(), columns.end(),
	                   [&](const ColumnInfo &c) { return StringUtil::Lower(c.name) == StringUtil::Lower(name); });
}

//! Offsets are named per sidecar so several can be in flight at once.
std::string OffsetTable(const std::string &sidecar) {
	return "__cp_off_" + sidecar;
}

//! dst_max + 1 - src_min, not dst_max + 1. A source id may be negative, in which case
//! adding dst_max + 1 alone can land back inside the destination's occupied range.
//! Subtracting the source minimum maps the incoming range to start immediately after the
//! destination's maximum, whatever its sign.
std::string OffsetSQL(const std::string &destination, const std::string &source, const std::string &sidecar) {
	return "CREATE OR REPLACE TEMP TABLE " + OffsetTable(sidecar) + " AS SELECT (SELECT coalesce(max(id), -1) FROM " +
	       QualifiedName(destination, sidecar) + ") + 1 - (SELECT coalesce(min(id), 0) FROM " +
	       QualifiedName(source, sidecar) + ") AS off;\n";
}

std::string OffsetExpr(const std::string &sidecar) {
	return "(SELECT off FROM " + OffsetTable(sidecar) + ")";
}

//! The `city.extensions` one source file declares, as a scalar subquery: NULL when it
//! declares none, or has no footer.
std::string SourceExtensionsExpr(const std::string &source, const std::string &table) {
	return "(SELECT cityparquet_city_field(city, 'extensions') FROM " + QualifiedName(source, "__cityparquet") +
	       " WHERE role = 'object' AND table_name = " + Literal(table) + ")";
}

} // namespace

std::string BuildMergeSQL(ClientContext &context, const std::string &destination, const std::string &source,
                          const MergeOptions &options) {
	auto destination_tables = ObjectTablesInSchema(context, destination);
	auto source_tables = ObjectTablesInSchema(context, source, false, PackageAccess::READ);
	if (!options.tables.empty()) {
		std::vector<std::string> filtered;
		for (const auto &table : source_tables) {
			if (std::find(options.tables.begin(), options.tables.end(), table) != options.tables.end()) {
				filtered.push_back(table);
			}
		}
		source_tables = std::move(filtered);
	}

	const auto destination_sidecars = SidecarTablesInSchema(context, destination);
	const auto source_sidecars = SidecarTablesInSchema(context, source, PackageAccess::READ);

	std::string sql;

	// ---- Phase 1: preconditions, before any mutation -----------------------
	// Object ids must be unique across the WHOLE destination package, not merely the
	// target module: parents, children and feature_id all resolve by bare id across
	// files, so a Road colliding with a Building id is still a collision.
	{
		std::vector<std::string> destination_ids;
		destination_ids.reserve(destination_tables.size());
		for (const auto &table : destination_tables) {
			destination_ids.push_back("SELECT id FROM " + QualifiedName(destination, table));
		}
		std::vector<std::string> incoming_ids;
		incoming_ids.reserve(source_tables.size());
		for (const auto &table : source_tables) {
			incoming_ids.push_back("SELECT id FROM " + QualifiedName(source, table));
		}
		sql += std::string(CHECK_STATEMENT) +
		       "SELECT error('cityparquet_merge: duplicate id ' || id ||\n"
		       "  ' -- the destination already contains it; ids are identity, so the merge is refused rather '\n"
		       "  'than renaming silently') FROM (" +
		       Join(incoming_ids, " UNION ALL ") + ") s WHERE s.id IN (" + Join(destination_ids, " UNION ALL ") +
		       ");\n";
	}

	// One CRS per package, with no per-row escape hatch, so what comes in has to be in the
	// CRS the destination already declares; reprojection is not performed. Both sides are
	// footers here, so neither needs resolving first -- but both are read the same way
	// insert_cityjson reads its destination, and for the same two reasons: a DISTINCT over
	// every footer trips over a sidecar's crs-less one, and a stated `crs: null` has to be
	// told apart from a footer that is simply missing. Same tri-state rule as insert, from
	// the same builders, so the two cannot drift apart again.
	sql += OneCrsPerPackageSQL("cityparquet_merge", destination, "destination");
	sql += OneCrsPerPackageSQL("cityparquet_merge", source, "source");
	{
		CrsCheckWording wording;
		wording.function = "cityparquet_merge";
		wording.source_noun = "the source package";
		wording.source_unknown_hint = "give the source package that CRS with cityparquet_write(..., crs => ...) "
		                              "and reload it before merging";
		wording.destination_unknown_hint = "give the destination package that CRS with "
		                                   "cityparquet_write(..., crs => ...) and reload it before merging";
		sql += CrsPreconditionSQL(wording, DeclaredCrsExpr(destination), CrsStatedExpr(destination),
		                          DeclaredCrsExpr(source), CrsStatedExpr(source));
	}

	// Extension declarations travel with the files that carry the names (spec
	// 06-extensions.mdx). A namespace the two packages declare for different
	// extensions would denote two extensions in one package: cityparquet_merge_extensions
	// refuses it, and running it here, before anything is written, leaves the
	// destination untouched.
	for (const auto &table : source_tables) {
		sql += std::string(CHECK_STATEMENT) + "SELECT COUNT(cityparquet_merge_extensions(city, " +
		       SourceExtensionsExpr(source, table) + ")) FROM " + QualifiedName(destination, "__cityparquet") +
		       " WHERE role = 'object';\n";
	}

	// ---- Phase 2: schema evolution, before any INSERT ----------------------
	std::map<std::string, std::vector<ColumnInfo>> destination_columns;
	PendingTables pending;
	for (const auto &table : source_tables) {
		const auto exists =
		    std::find(destination_tables.begin(), destination_tables.end(), table) != destination_tables.end();
		if (!exists) {
			if (!options.create_tables) {
				throw BinderException("cityparquet_merge: destination schema '%s' has no '%s' table and "
				                      "create_tables is false",
				                      destination, table);
			}
			// Create the module table AND its bookkeeping row together: a module table
			// without one cannot be written with valid footer metadata.
			sql += "CREATE TABLE IF NOT EXISTS " + QualifiedName(destination, table) + " AS SELECT * FROM " +
			       QualifiedName(source, table) + " WHERE false;\n";
			// No FROM on the outer SELECT, deliberately. With `ANY_VALUE(city) FROM
			// __cityparquet` up here the statement is an aggregate query, which yields
			// exactly one row whatever the WHERE says -- so the NOT EXISTS guard never
			// fired and two pragmas batched in one submission each added a row for the
			// same table. The aggregate belongs in a scalar subquery.
			sql += "INSERT INTO " + QualifiedName(destination, "__cityparquet") +
			       " (table_name, file_name, role, city) SELECT " + Literal(table) + ", " +
			       Literal(table + ".parquet") + ", 'object', (SELECT ANY_VALUE(city) FROM " +
			       QualifiedName(destination, "__cityparquet") + ") WHERE NOT EXISTS (SELECT 1 FROM " +
			       QualifiedName(destination, "__cityparquet") + " WHERE table_name = " + Literal(table) + ");\n";
			auto created = TableColumns(context, source, table);
			// It does not exist for the reconcile at the end of this script either -- a
			// generator reads the catalog before its script runs -- so its columns are handed over
			// rather than looked up. Without this a destination row that has just become
			// the parent of an incoming one never gets the reciprocal children entry.
			PendingTable entry;
			entry.has_children_roles = false;
			for (const auto &column : created) {
				const auto lowered = StringUtil::Lower(column.name);
				if (MatchesLodSuffix(lowered, "geometry_lod")) {
					entry.geometry_columns.push_back(column);
				} else if (lowered == "bbox") {
					entry.has_bbox = true;
				} else if (lowered == "children_roles") {
					entry.has_children_roles = true;
				}
			}
			pending[table] = std::move(entry);
			destination_columns[table] = std::move(created);
			continue;
		}

		auto existing = TableColumns(context, destination, table);
		const auto incoming = TableColumns(context, source, table);
		for (const auto &column : incoming) {
			const auto *match = FindColumn(existing, column.name);
			if (match == nullptr) {
				sql += "ALTER TABLE " + QualifiedName(destination, table) + " ADD COLUMN IF NOT EXISTS " +
				       Quoted(column.name) + " " + SqlTypeName(column.type) + ";\n";
				existing.push_back(column);
				continue;
			}
			const auto widened = WidenedType(match->type, column.type, "cityparquet_merge", column.name);
			if (widened.id() != LogicalTypeId::INVALID) {
				LogWidening(context, "cityparquet_merge", QualifiedName(destination, table), column.name, match->type,
				            column.type, widened);
				sql += "ALTER TABLE " + QualifiedName(destination, table) + " ALTER COLUMN " + Quoted(column.name) +
				       " SET DATA TYPE " + SqlTypeName(widened) + WidenedUsing(match->type, widened, column.name) +
				       ";\n";
			}
		}
		destination_columns[table] = existing;
	}

	// Every destination object footer, those just registered included, declares every
	// namespace the merged files declare: the same declaration in every file.
	for (const auto &table : source_tables) {
		sql += "UPDATE " + QualifiedName(destination, "__cityparquet") +
		       " SET city = cityparquet_merge_extensions(city, " + SourceExtensionsExpr(source, table) +
		       ") WHERE role = 'object';\n";
	}

	// ---- Phase 3: sidecar merge with id remap ------------------------------
	for (const auto &sidecar : source_sidecars) {
		const auto in_destination =
		    std::find(destination_sidecars.begin(), destination_sidecars.end(), sidecar) != destination_sidecars.end();
		if (!in_destination) {
			sql += "CREATE TABLE IF NOT EXISTS " + QualifiedName(destination, sidecar) + " AS SELECT * FROM " +
			       QualifiedName(source, sidecar) + " WHERE false;\n";
			sql += "INSERT INTO " + QualifiedName(destination, "__cityparquet") +
			       " (table_name, file_name, role, city) SELECT " + Literal(sidecar) + ", " +
			       Literal(sidecar + ".parquet") + ", 'sidecar', NULL WHERE NOT EXISTS (SELECT 1 FROM " +
			       QualifiedName(destination, "__cityparquet") + " WHERE table_name = " + Literal(sidecar) + ");\n";
		} else {
			// A sidecar needs schema evolution just as a module table does. The
			// implicit_geometries sidecar carries per-LoD columns, so two packages whose
			// relative geometries use different LoDs have genuinely different sidecar
			// schemas and the INSERT below would name a column the destination has never
			// had.
			auto existing = TableColumns(context, destination, sidecar);
			for (const auto &column : TableColumns(context, source, sidecar)) {
				if (FindColumn(existing, column.name) == nullptr) {
					sql += "ALTER TABLE " + QualifiedName(destination, sidecar) + " ADD COLUMN IF NOT EXISTS " +
					       Quoted(column.name) + " " + SqlTypeName(column.type) + ";\n";
				}
			}
		}
		// The offset depends on row data, so it is computed here rather than at plan
		// time -- a generator's view of the data is the state before the batch began.
		sql += OffsetSQL(destination, source, sidecar);
	}

	// ---- Phase 4: routed inserts -------------------------------------------
	for (const auto &table : source_tables) {
		const auto &columns = destination_columns[table];
		const auto incoming = TableColumns(context, source, table);

		std::vector<std::string> names;
		std::vector<std::string> values;
		for (const auto &column : columns) {
			names.push_back(Quoted(column.name));
			if (!HasColumn(incoming, column.name)) {
				// A column the destination has and the source does not: NULL, cast so the
				// INSERT's types line up.
				values.push_back("NULL::" + SqlTypeName(column.type));
				continue;
			}
			const auto lowered = StringUtil::Lower(column.name);
			// The anchored LoD grammar, not a bare prefix: `material_lodging` is an
			// ordinary source attribute and handing it to cityjson_shift_appearance_ids
			// would abort the merge.
			const bool is_material =
			    MatchesLodSuffix(lowered, "material_lod") &&
			    std::find(source_sidecars.begin(), source_sidecars.end(), "materials") != source_sidecars.end();
			const bool is_texture =
			    MatchesLodSuffix(lowered, "texture_lod") &&
			    std::find(source_sidecars.begin(), source_sidecars.end(), "textures") != source_sidecars.end();
			const bool is_implicit = lowered == "implicit_geometry" &&
			                         std::find(source_sidecars.begin(), source_sidecars.end(), "implicit_geometries") !=
			                             source_sidecars.end();
			if (is_implicit) {
				values.push_back(ShiftedImplicitGeometry(OffsetExpr("implicit_geometries")));
			} else if (is_material) {
				values.push_back("cityjson_shift_appearance_ids(" + Quoted(column.name) + ", " +
				                 OffsetExpr("materials") + ")");
			} else if (is_texture) {
				values.push_back("cityjson_shift_appearance_ids(" + Quoted(column.name) + ", " +
				                 OffsetExpr("textures") + ")");
			} else if (NeedsJsonEncoding(column.type, FindColumn(incoming, column.name)->type, column.name)) {
				values.push_back("cityparquet_to_json(" + Quoted(column.name) + ")");
			} else {
				values.push_back(Quoted(column.name));
			}
		}
		sql += "INSERT INTO " + QualifiedName(destination, table) + " (" + Join(names, ", ") + ") SELECT " +
		       Join(values, ", ") + " FROM " + QualifiedName(source, table) + ";\n";
	}

	// Sidecar rows go in after the object rows so the offsets above are still valid
	// while the references are rewritten.
	const bool has_materials =
	    std::find(source_sidecars.begin(), source_sidecars.end(), "materials") != source_sidecars.end();
	const bool has_textures =
	    std::find(source_sidecars.begin(), source_sidecars.end(), "textures") != source_sidecars.end();
	for (const auto &sidecar : source_sidecars) {
		auto columns = TableColumns(context, source, sidecar);
		std::vector<std::string> names;
		std::vector<std::string> values;
		for (const auto &column : columns) {
			names.push_back(Quoted(column.name));
			const auto lowered = StringUtil::Lower(column.name);
			if (lowered == "id") {
				values.push_back("id + " + OffsetExpr(sidecar));
				continue;
			}
			// A relative geometry holds appearance of its own, so its material and
			// texture references need the same shift the object rows got. Moving the
			// sidecar rows while leaving their references behind would repoint every
			// relative geometry at whichever definition already occupied that id.
			const char *kind = nullptr;
			if (has_materials && MatchesLodSuffix(lowered, "material_lod")) {
				kind = "material";
			} else if (has_textures && MatchesLodSuffix(lowered, "texture_lod")) {
				kind = "texture";
			}
			if (kind == nullptr) {
				values.push_back(Quoted(column.name));
				continue;
			}
			values.push_back("cityjson_shift_appearance_ids(" + Quoted(column.name) + ", " +
			                 OffsetExpr(std::string(kind) == "material" ? "materials" : "textures") + ")");
		}
		sql += "INSERT INTO " + QualifiedName(destination, sidecar) + " (" + Join(names, ", ") + ") SELECT " +
		       Join(values, ", ") + " FROM " + QualifiedName(source, sidecar) + ";\n";
		sql += "DROP TABLE IF EXISTS " + OffsetTable(sidecar) + ";\n";
	}

	// ---- Phase 5: derived state --------------------------------------------
	// Incremental bbox: the destination's own rows keep their stored boxes.
	std::vector<std::string> added;
	added.reserve(source_tables.size());
	for (const auto &table : source_tables) {
		added.push_back("SELECT id FROM " + QualifiedName(source, table));
	}
	sql += BuildReconcileSQL(context, destination, {}, pending, Join(added, " UNION ALL "));
	sql += CHECK_CLEANUP;
	return sql;
}

namespace {

MergeOptions OptionsFromParameters(const FunctionParameters &parameters) {
	MergeOptions options;
	auto create = parameters.named_parameters.find("create_tables");
	if (create != parameters.named_parameters.end()) {
		options.create_tables = BooleanValue::Get(create->second);
	}
	auto tables = parameters.named_parameters.find("tables");
	if (tables != parameters.named_parameters.end()) {
		for (const auto &value : ListValue::GetChildren(tables->second)) {
			options.tables.push_back(StringUtil::Lower(value.ToString()));
		}
	}
	return options;
}

std::string PragmaMerge(ClientContext &context, const FunctionParameters &parameters) {
	return BuildMergeSQL(context, parameters.values[0].ToString(), parameters.values[1].ToString(),
	                     OptionsFromParameters(parameters));
}

void MergeSQLScalar(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t destination, string_t source) {
		    return StringVector::AddString(
		        result, BuildMergeSQL(context, destination.GetString(), source.GetString(), MergeOptions()));
	    });
}

} // namespace

void RegisterCityParquetMergeFunctions(ExtensionLoader &loader) {
	auto pragma = PragmaFunction::PragmaCall(
	    "cityparquet_merge", PragmaMerge, {LogicalType(LogicalTypeId::VARCHAR), LogicalType(LogicalTypeId::VARCHAR)});
	// Named parameters: a call that leaves one out does not pass it.
	pragma.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("create_tables", LogicalType(LogicalTypeId::BOOLEAN));
		options.Add("tables", LogicalType::LIST(LogicalType(LogicalTypeId::VARCHAR)));
	});
	RegisterDocumented(loader, std::move(pragma),
	                   {{"destination", "source"},
	                    "Merges one CityParquet package schema into another, renumbering sidecar ids, and refuses the "
	                    "whole merge on an id collision or a CRS mismatch.",
	                    "PRAGMA cityparquet_merge('delft', 'utrecht');",
	                    {"cityparquet", "package"}});

	ScalarFunction merge_sql("cityparquet_merge_sql",
	                         {LogicalType(LogicalTypeId::VARCHAR), LogicalType(LogicalTypeId::VARCHAR)},
	                         LogicalType(LogicalTypeId::VARCHAR), MergeSQLScalar);
	RegisterDocumented(loader, std::move(merge_sql),
	                   {{"destination", "source"},
	                    "Returns the SQL that PRAGMA cityparquet_merge would run, without running it.",
	                    "cityparquet_merge_sql('delft', 'utrecht')",
	                    {"cityparquet", "package"}});
}

} // namespace cityjson
} // namespace duckdb
