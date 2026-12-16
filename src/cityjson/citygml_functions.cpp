#ifdef CITYJSON_HAS_CITYGML

#include "cityjson/citygml_functions.hpp"
#include "cityjson/citygml_ffi.h"
#include "cityjson/function_docs.hpp"

#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/scalar_function.hpp"

namespace duckdb {
namespace cityjson {

namespace {

void CityGMLVersionFunction(DataChunk &args, ExpressionState &, Vector &result) {
	const auto count = args.size();
	auto contents = args.data[0].Values<string_t>();
	auto writer = FlatVector::Writer<string_t>(result, count);
	for (idx_t i = 0; i < count; i++) {
		const auto entry = contents[i];
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		const auto content = entry.GetValue();
		switch (citygml_ffi_version(reinterpret_cast<const uint8_t *>(content.GetData()), content.GetSize())) {
		case 2:
			writer.WriteValue(string_t("2.0"));
			break;
		case 3:
			writer.WriteValue(string_t("3.0"));
			break;
		default:
			writer.WriteNull();
		}
	}
}

} // namespace

void RegisterCityGMLFunctions(ExtensionLoader &loader) {
	ScalarFunction version("cityjson_citygml_version", {LogicalType(LogicalTypeId::VARCHAR)},
	                       LogicalType(LogicalTypeId::VARCHAR), CityGMLVersionFunction);
	RegisterDocumented(loader, std::move(version),
	                   {{"content"},
	                    "Returns the CityGML version ('2.0' or '3.0') of a document given as text, or NULL when the "
	                    "text is not CityGML of a version this extension reads.",
	                    "cityjson_citygml_version('<CityModel "
	                    "xmlns=\"http://www.opengis.net/citygml/2.0\"><cityObjectMember/></CityModel>')",
	                    {"citygml"}});
}

} // namespace cityjson
} // namespace duckdb

#endif // CITYJSON_HAS_CITYGML
