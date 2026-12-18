#ifdef CITYJSON_HAS_CITYGML

#include "cityjson/citygml_functions.hpp"
#include "cityjson/citygml_ffi.h"
#include "cityjson/function_docs.hpp"
#include "cityjson/reader.hpp"
#include "cityjson/table_function.hpp"

#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"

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

unique_ptr<FunctionData> CityGMLBind(ClientContext &context, TableFunctionBindInput &input,
                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs.empty()) {
		throw BinderException("read_citygml requires a file path");
	}
	std::string file_name = StringValue::Get(input.inputs[0]);
	auto options = ParseCityJSONReadOptions(input, "read_citygml");

	std::unique_ptr<CityJSONReader> reader;
	try {
		// CityGML only: a file that is not CityGML is refused here rather than
		// handed to a CityJSON reader.
		reader = OpenCityJSONFileOfKind(context, ReaderKind::CityGML, file_name, options.sample_lines);
	} catch (const CityJSONError &e) {
		throw BinderException("Failed to open CityGML file: " + std::string(e.what()));
	}

	return BindCityJSONRead(context, input, return_types, names, "read_citygml", std::move(reader), true,
	                        ReaderKind::CityGML);
}

TableFunction CreateReadCityGMLTableFunction() {
	// read_cityjsonseq with another bind: a CityGML document reaches the scan as
	// the lines of a CityJSONSeq stream.
	auto func = CreateReadCityJSONSeqTableFunction();
	func.name = "read_citygml";
	func.bind = CityGMLBind;
	return func;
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

	RegisterDocumented(
	    loader, CreateReadCityGMLTableFunction(),
	    {{"path"},
	     "Reads a CityGML 2.0 or 3.0 document (.gml, .xml) as one row per city object, with the same columns as "
	     "read_cityjson.",
	     "SELECT object_type, COUNT(*) FROM read_citygml('building.gml') GROUP BY ALL;",
	     {"citygml", "read"}});
}

} // namespace cityjson
} // namespace duckdb

#endif // CITYJSON_HAS_CITYGML
