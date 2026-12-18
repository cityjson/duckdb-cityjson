#ifdef CITYJSON_HAS_CITYGML

#include "cityjson/citygml_writer.hpp"
#include "cityjson/citygml_ffi.h"
#include "cityjson/citygml_io.hpp"
#include "cityjson/error.hpp"
#include "cityjson/file_output.hpp"

#include <array>
#include <cmath>
#include <limits>

namespace duckdb {
namespace cityjson {

namespace {

// The library's writer, aborted unless Finish() took it.
struct OpenWriter {
	OpenWriter() = default;
	OpenWriter(const OpenWriter &) = delete;
	OpenWriter &operator=(const OpenWriter &) = delete;
	~OpenWriter() {
		if (writer != nullptr) {
			citygml_ffi_writer_abort(writer);
		}
	}

	citygml_writer *writer = nullptr;
};

// Never throws: a failed write stays in the stream, where FileOutput::Close()
// finds what the file system said.
int32_t WriteToStream(void *ctx, const uint8_t *buf, size_t len) {
	auto &out = *static_cast<std::ostream *>(ctx);
	out.write(reinterpret_cast<const char *>(buf), static_cast<std::streamsize>(len));
	return out.good() ? 0 : 1;
}

// Every coordinate triple under `node`: a vertex is an array of three numbers,
// wherever the geometry type nests it.
template <class F>
void ForEachVertex(const json &node, const F &visit) {
	if (!node.is_array()) {
		return;
	}
	if (node.size() == 3 && node[0].is_number() && node[1].is_number() && node[2].is_number()) {
		visit(node);
		return;
	}
	for (const auto &child : node) {
		ForEachVertex(child, visit);
	}
}

// What crosses to the library is CityJSON, whose vertices are integers against
// a transform, while CityGML states coordinates as numbers. So the step is taken
// from the coordinates: per axis the coarsest power of ten, down to 1e-9, that
// every coordinate is a multiple of. Metres stated to the millimetre get 0.001
// and degrees stated to nine decimals 1e-9, and the document says the numbers
// the rows hold.
Transform StepOfCoordinates(const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects) {
	constexpr int kFinest = 9;
	std::array<int, 3> decimals = {0, 0, 0};
	auto visit = [&decimals](const json &vertex) {
		for (size_t axis = 0; axis < 3; axis++) {
			const auto value = vertex[axis].get<double>();
			if (!std::isfinite(value)) {
				continue;
			}
			const auto tolerance = 4 * std::numeric_limits<double>::epsilon() * std::max(1.0, std::abs(value));
			while (decimals[axis] < kFinest) {
				const auto unit = std::pow(10.0, decimals[axis]);
				if (std::abs(std::round(value * unit) / unit - value) <= tolerance) {
					break;
				}
				decimals[axis]++;
			}
		}
	};
	for (const auto &feature : feature_objects) {
		for (const auto &object : feature.second) {
			const auto &body = object.second;
			auto geometry = body.find("geometry");
			if (geometry != body.end() && geometry->is_array()) {
				for (const auto &entry : *geometry) {
					auto boundaries = entry.find("boundaries");
					if (boundaries != entry.end()) {
						ForEachVertex(*boundaries, visit);
					}
				}
			}
			auto address = body.find("address");
			if (address != body.end() && address->is_array()) {
				for (const auto &entry : *address) {
					if (entry.is_object() && entry.contains("location") && entry["location"].is_object() &&
					    entry["location"].contains("boundaries")) {
						ForEachVertex(entry["location"]["boundaries"], visit);
					}
				}
			}
		}
	}
	// Literals, not pow(): the step must be the double a reader of "0.001" gets.
	static constexpr std::array<double, kFinest + 1> kSteps = {1.0,  0.1,  0.01, 0.001, 1e-4,
	                                                           1e-5, 1e-6, 1e-7, 1e-8,  1e-9};
	return Transform({kSteps[decimals[0]], kSteps[decimals[1]], kSteps[decimals[2]]}, {0.0, 0.0, 0.0});
}

} // namespace

json WriteCityGML(FileSystem &fs, const std::string &file_path, const CityGMLWriteOptions &options,
                  const CityJSONWriteMetadata &given_metadata,
                  const std::map<std::string, std::vector<std::pair<std::string, json>>> &feature_objects,
                  const std::vector<std::string> &feature_order, const std::optional<json> &appearance_header,
                  const std::map<std::string, json> &appearance_by_feature) {
	auto metadata = given_metadata;
	if (!metadata.transform.has_value()) {
		metadata.transform = StepOfCoordinates(feature_objects);
	}

	FileOutput output(fs, file_path);
	citygml_sink sink;
	sink.ctx = &output.Stream();
	sink.write = WriteToStream;

	json library_options = json::object();
	if (options.srs_name.has_value()) {
		library_options["srs_name"] = options.srs_name.value();
	}
	if (!options.ade_xmlns.empty()) {
		library_options["ade_xmlns"] = options.ade_xmlns;
	}
	if (!options.ade_schemas.empty()) {
		library_options["ade_schemas"] = options.ade_schemas;
	}
	const auto options_text = library_options.dump();

	// A failed write to the file is the file system's error to report, and
	// Close() has its message; anything else is the library's. The library's
	// writer goes first, while the stream it flushes into is open, and the
	// document it leaves is not one: it is removed.
	OpenWriter open;
	auto fail = [&](char *library_error) {
		auto message = TakeCityGMLString(library_error);
		if (open.writer != nullptr) {
			citygml_ffi_writer_abort(open.writer);
			open.writer = nullptr;
		}
		try {
			output.Close();
		} catch (...) {
			fs.TryRemoveFile(file_path);
			throw;
		}
		fs.TryRemoveFile(file_path);
		throw CityJSONError::Conversion(message, file_path);
	};

	bool header_pending = true;
	CityJSONWriter::EmitCityJSONSeq(metadata, feature_objects, feature_order, appearance_header, appearance_by_feature,
	                                [&](const std::string &line) {
		                                const auto *data = reinterpret_cast<const uint8_t *>(line.data());
		                                char *error = nullptr;
		                                int32_t status;
		                                if (header_pending) {
			                                header_pending = false;
			                                status = citygml_ffi_writer_open(
			                                    &sink, options.version, data, line.size(),
			                                    reinterpret_cast<const uint8_t *>(options_text.data()),
			                                    options_text.size(), &open.writer, &error);
		                                } else {
			                                status = citygml_ffi_writer_write(open.writer, data, line.size(), &error);
		                                }
		                                if (status != CITYGML_FFI_OK) {
			                                fail(error);
		                                }
	                                });

	char *report = nullptr;
	char *error = nullptr;
	auto *writer = open.writer;
	open.writer = nullptr; // finish frees it, whether or not it succeeds
	if (citygml_ffi_writer_finish(writer, &report, &error) != CITYGML_FFI_OK) {
		fail(error);
	}
	output.Close();
	return json_utils::ParseJson(TakeCityGMLString(report));
}

} // namespace cityjson
} // namespace duckdb

#endif // CITYJSON_HAS_CITYGML
