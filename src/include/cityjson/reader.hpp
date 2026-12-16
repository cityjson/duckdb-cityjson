#pragma once

#include "cityjson/types.hpp"
#include "cityjson/cityjson_types.hpp"
#include "cityjson/column_types.hpp"
#include "cityjson/json_utils.hpp"
#include <string>
#include <vector>
#include <memory>
#include <istream>

namespace duckdb {
class ClientContext;
}

namespace duckdb {
namespace cityjson {

/**
 * Abstract base class for CityJSON readers
 * Provides interface for reading CityJSON and CityJSONSeq formats
 */
class CityJSONReader {
public:
	virtual ~CityJSONReader() = default;

	/**
	 * Get reader name/identifier
	 * Typically returns the file path
	 *
	 * @return Reader name
	 */
	virtual std::string Name() const = 0;

	/**
	 * Read CityJSON metadata (version, transform, CRS, etc.)
	 * Does not read CityObjects, only metadata fields
	 *
	 * @return CityJSON struct with metadata populated
	 * @throws CityJSONError on read or parse failure
	 */
	virtual CityJSON ReadMetadata() const = 0;

	/**
	 * Read all chunks from the file
	 * Loads entire file and divides into chunks
	 *
	 * @return CityJSONFeatureChunk containing all data
	 * @throws CityJSONError on read or parse failure
	 */
	virtual CityJSONFeatureChunk ReadAllChunks() const = 0;

	/**
	 * Read first N features from the file
	 * Used for schema inference and sampling
	 *
	 * @param n Number of features to read
	 * @return Vector of CityJSONFeature records
	 * @throws CityJSONError on read or parse failure
	 */
	virtual std::vector<CityJSONFeature> ReadNFeatures(size_t n) const = 0;

	/**
	 * Get complete column schema
	 * Includes both predefined columns and inferred attribute columns
	 * Performs schema inference by sampling features
	 *
	 * @return Vector of Column definitions
	 * @throws CityJSONError on schema inference failure
	 */
	virtual std::vector<Column> Columns() const = 0;

	/**
	 * Count total city objects without retaining all features
	 * Default implementation reads all chunks; streaming readers should override
	 *
	 * @return Total number of city objects
	 * @throws CityJSONError on read or parse failure
	 */
	virtual size_t CountCityObjects() const;

	/**
	 * Count features, not CityObjects. One feature may carry several CityObjects
	 * (a Building plus its BuildingParts), so the two differ by roughly 2x on
	 * 3DBAG data -- reporting one as the other is a factual error, not a rounding.
	 *
	 * @return Total number of features
	 * @throws CityJSONError on read or parse failure
	 */
	virtual size_t CountFeatures() const;

	/**
	 * Read the next feature incrementally.
	 * Default implementation returns nullopt (not supported by this reader).
	 */
	virtual std::optional<CityJSONFeature> ReadNextFeature() const {
		return std::nullopt;
	}
};

/**
 * Reader for standard CityJSON format (.city.json)
 * Loads entire JSON file into memory
 */
class LocalCityJSONReader : public CityJSONReader {
public:
	/**
	 * Construct reader for local CityJSON file
	 *
	 * @param file_path Path to .city.json file
	 * @param sample_lines Number of features to sample for schema inference
	 */
	explicit LocalCityJSONReader(const std::string &file_path, size_t sample_lines = 100);

	/**
	 * Construct reader from pre-loaded content
	 *
	 * @param name Display name (e.g. file path or URL)
	 * @param content File content as string
	 * @param sample_lines Number of features to sample for schema inference
	 */
	LocalCityJSONReader(const std::string &name, std::string content, size_t sample_lines);

	std::string Name() const override;
	CityJSON ReadMetadata() const override;
	CityJSONFeatureChunk ReadAllChunks() const override;
	std::vector<CityJSONFeature> ReadNFeatures(size_t n) const override;
	std::vector<Column> Columns() const override;

private:
	std::string file_path_;              // Path to CityJSON file
	size_t sample_lines_;                // Number of features to sample for schema inference
	std::optional<std::string> content_; // Pre-loaded file content (for remote files)

	// Caching fields (mutable for lazy initialization in const methods)
	mutable std::optional<CityJSON> cached_metadata_;
	mutable std::optional<std::vector<Column>> cached_columns_;

	// Parse-once cache. ReadMetadata / ReadNFeatures / ReadAllChunks / Columns all
	// need the document, and each used to re-parse the file (a bind alone parsed it
	// 3-4 times, insert_cityjson 6-9). A reader instance is tied to one file, so
	// there is nothing to invalidate.
	mutable std::optional<json> cached_json_;

	// Internal helper: the parsed document (parsed on first use, then cached)
	const json &LoadJson() const;
};

/**
 * Reader for CityJSONSeq format (.city.jsonl)
 * Newline-delimited JSON format with streaming support
 *
 * Uses DuckDB's FileHandle so local files, HTTP, S3, GCS, etc. are read
 * incrementally rather than loaded entirely into memory.
 */
class LocalCityJSONSeqReader : public CityJSONReader {
public:
	/**
	 * Construct reader using DuckDB FileSystem
	 *
	 * @param context DuckDB client context (provides FileSystem access)
	 * @param file_path Path or URL to .city.jsonl file
	 * @param sample_lines Number of features to sample for schema inference
	 */
	LocalCityJSONSeqReader(duckdb::ClientContext &context, const std::string &file_path, size_t sample_lines = 100);

	std::string Name() const override;
	CityJSON ReadMetadata() const override;
	CityJSONFeatureChunk ReadAllChunks() const override;
	std::vector<CityJSONFeature> ReadNFeatures(size_t n) const override;
	std::vector<Column> Columns() const override;
	size_t CountCityObjects() const override;

	/**
	 * Read the next feature line from the stream.
	 * Returns nullopt when the stream is exhausted.
	 */
	std::optional<CityJSONFeature> ReadNextFeature() const override;

protected:
	// A reader of something that is not a CityJSONSeq file but yields the same lines
	// (CityGML, converted as it is read) derives from this one and supplies them: it
	// constructs with DeferOpen and overrides IsOpen, OpenHandle and NextLine.
	struct DeferOpen {};
	LocalCityJSONSeqReader(duckdb::ClientContext &context, const std::string &file_path, size_t sample_lines,
	                       DeferOpen);

	// Whether the source of lines is open.
	virtual bool IsOpen() const;

	// Open the source of lines, or reopen it, positioned at the header line.
	virtual void OpenHandle() const;

	// The next line without its line terminator (every '\r' removed, as FileHandle::ReadLine
	// does), or nullopt once the stream is exhausted. Reads the handle in fixed-size
	// chunks, and the stream ends at the first read that returns no bytes -- never at a
	// comparison of position against size, which a handle need not keep consistent
	// (a browser file handle under DuckDB-Wasm does not, and the scan never ended).
	virtual std::optional<std::string> NextLine() const;

	std::string file_path_;              // Path to CityJSONSeq file
	duckdb::ClientContext &context_;     // DuckDB client context for FileSystem access
	mutable bool metadata_read_ = false; // Whether the metadata line has been consumed

private:
	size_t sample_lines_; // Number of features to sample for schema inference

	// Caching fields (mutable for lazy initialization in const methods)
	mutable std::optional<CityJSON> cached_metadata_;
	mutable std::optional<std::vector<Column>> cached_columns_;
	mutable std::unique_ptr<duckdb::FileHandle> handle_; // FileHandle for incremental reads

	// Line splitting over the handle: bytes read but not yet returned as a line, the
	// offset of the first unreturned byte, and whether a read has come back empty.
	mutable std::string line_buffer_;
	mutable size_t line_pos_ = 0;
	mutable bool stream_exhausted_ = false;
	// Bytes the next refill asks the handle for. A remote handle gets large, growing
	// requests: each Read on an HTTP handle is a range request, and httpfs does not
	// read ahead on DuckDB 2.0, so a small fixed chunk is one round trip per chunk.
	mutable idx_t read_chunk_ = 0;

	// Reposition at the first feature line, so a whole-file or sampling read can run
	// again on a reader that has already been consumed.
	void Rewind() const;
};

/**
 * Factory function to open any CityJSON file format
 * Automatically detects format from file extension:
 * - .city.json or .json → LocalCityJSONReader
 * - .city.jsonl or .jsonl → LocalCityJSONSeqReader
 *
 * @param file_name Path to CityJSON file
 * @return Unique pointer to appropriate reader implementation
 * @throws CityJSONError if format cannot be determined or file doesn't exist
 */
/**
 * Factory function using DuckDB FileSystem API for remote/local files.
 * CityJSONSeq files are opened incrementally via FileHandle rather than
 * loaded entirely into memory.
 *
 * @param context DuckDB client context
 * @param file_name Path or URL to CityJSON file
 * @param sample_lines Number of features to sample for schema inference
 * @return Unique pointer to appropriate reader implementation
 */
std::unique_ptr<CityJSONReader> OpenAnyCityJSONFile(duckdb::ClientContext &context, const std::string &file_name,
                                                    size_t sample_lines = 100);

/**
 * Sequence-only factory for read_cityjsonseq.
 *
 * Always returns a LocalCityJSONSeqReader, regardless of file extension or content.
 * Unlike OpenAnyCityJSONFile this performs no format auto-detection, so a regular
 * CityJSON document passed to read_cityjsonseq surfaces as a format error during
 * ReadMetadata() rather than as a silent empty scan.
 *
 * @param context DuckDB client context
 * @param file_name Path or URL to CityJSONSeq file
 * @param sample_lines Number of features to sample for schema inference
 * @return Unique pointer to a LocalCityJSONSeqReader
 */
std::unique_ptr<CityJSONReader> OpenCityJSONSeqFile(duckdb::ClientContext &context, const std::string &file_name,
                                                    size_t sample_lines = 100);

/**
 * Which factory a bind opened its reader with.
 *
 * The streaming scan cannot inherit the bind's reader — schema inference has already
 * driven that one past the point a scan needs to start from — so it constructs a second
 * reader over the same path in init_global. Recording the choice here is what keeps the
 * two in agreement: auto-detection is not idempotent with respect to the caller. The
 * CityJSONSeq header cjseq actually writes carries an empty `"CityObjects"` key, which
 * makes OpenAnyCityJSONFile's content sniff classify the file as full CityJSON whenever
 * the name does not end in `.jsonl` — so `read_cityjsonseq('x.city.json')` bound a
 * sequence reader and then scanned with a document reader, which fails on line 2.
 */
enum class ReaderKind : uint8_t {
	//! OpenAnyCityJSONFile — detect the format from the extension, then from the content.
	Auto,
	//! OpenCityJSONSeqFile — CityJSONSeq only, never auto-detected.
	CityJSONSeq,
	//! FlatCityBuf only, via FlatCityBufReader.
	FlatCityBuf,
	//! Wavefront OBJ only, via OBJReader.
	Obj,
	//! CityGML 2.0 or 3.0 only, via CityGMLReader.
	CityGML,
};

/**
 * The reader kind a read_* table function opens with.
 *
 * A caller replaying a recorded choice — the streaming scan in init_global, COPY's
 * reopen of its source — names the function, not the factory, and never restates the
 * mapping.
 */
ReaderKind ReaderKindForFunction(const std::string &read_function);

/**
 * The reader kind a bare path implies, for `metadata_from` where no read function
 * names one. Suffix-based, defaulting to Auto when the suffix is unknown.
 */
ReaderKind ReaderKindForPath(const std::string &path);

/**
 * Open `file_name` with the factory `kind` names.
 *
 * The kind → factory mapping lives here, beside the factories themselves, so a caller
 * replaying a recorded choice never has to restate it.
 */
std::unique_ptr<CityJSONReader> OpenCityJSONFileOfKind(duckdb::ClientContext &context, ReaderKind kind,
                                                       const std::string &file_name, size_t sample_lines = 100);

} // namespace cityjson
} // namespace duckdb
