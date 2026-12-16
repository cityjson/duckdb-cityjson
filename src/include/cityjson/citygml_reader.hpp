#pragma once

#ifdef CITYJSON_HAS_CITYGML

#include "cityjson/reader.hpp"

#include <memory>
#include <string>

namespace duckdb {
namespace cityjson {

/**
 * Reader for CityGML 2.0 and 3.0.
 *
 * The citygml Rust crates (rust/citygml-ffi) convert the document to a CityJSON
 * header and one CityJSONFeature at a time, as the JSON a CityJSONSeq file holds,
 * so this reader is the CityJSONSeq reader over lines that come from that
 * conversion instead of from a file. Nothing about CityGML is decided here.
 *
 * The document is read through DuckDB's FileSystem (local files, HTTP, object
 * stores, a browser's registered buffers), as are the ADE schemas it names by a
 * relative path. Opening makes one pass over the whole document for what its
 * objects need from elsewhere in it; the features then stream.
 */
class CityGMLReader final : public LocalCityJSONSeqReader {
public:
	CityGMLReader(duckdb::ClientContext &context, const std::string &file_path, size_t sample_lines = 100);
	~CityGMLReader() override;

	//! The document's CityGML version: "2.0" or "3.0".
	std::string Version() const;

	//! The whole document as CityJSONSeq text: the header line, then a line per feature.
	std::string ReadCityJSONSeqText() const;

protected:
	bool IsOpen() const override;
	void OpenHandle() const override;
	std::optional<std::string> NextLine() const override;

private:
	struct Session;
	mutable std::unique_ptr<Session> session_;
	// Whether the next line is the header's.
	mutable bool header_pending_ = true;
};

//! Whether `path` names a CityGML document by its extension (.gml, .xml).
bool HasCityGMLExtension(const std::string &path);

//! Whether `content` starts as an XML document does: its first byte after any
//! whitespace or byte order mark is '<'.
bool LooksLikeXml(const std::string &content);

} // namespace cityjson
} // namespace duckdb

#endif // CITYJSON_HAS_CITYGML
