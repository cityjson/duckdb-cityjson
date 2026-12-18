#ifdef CITYJSON_HAS_CITYGML

#include "cityjson/citygml_reader.hpp"
#include "cityjson/citygml_ffi.h"
#include "cityjson/citygml_io.hpp"
#include "cityjson/error.hpp"
#include "cityjson/json_utils.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/extension_helper.hpp"

namespace duckdb {
namespace cityjson {

// ============================================================
// File access for the library
// ============================================================

CityGMLFileAccess::CityGMLFileAccess(ClientContext &context) : context_(context) {
}

citygml_io CityGMLFileAccess::Callbacks() {
	citygml_io io;
	io.ctx = this;
	io.open = Open;
	io.read = Read;
	io.close = Close;
	return io;
}

void CityGMLFileAccess::ClearError() {
	error_.clear();
}

std::string CityGMLFileAccess::TakeError() {
	std::string error = std::move(error_);
	error_.clear();
	return error;
}

void *CityGMLFileAccess::Open(void *ctx, const char *path) {
	auto &self = *static_cast<CityGMLFileAccess *>(ctx);
	try {
		const std::string file_path(path);
		if (json_utils::IsRemoteFile(file_path)) {
			ExtensionHelper::AutoLoadExtension(self.context_, "httpfs");
		}
		auto &fs = FileSystem::GetFileSystem(self.context_);
		auto handle = fs.OpenFile(file_path, FileOpenFlags::FILE_FLAGS_READ);
		if (!handle) {
			self.error_ = "Failed to open file: " + file_path;
			return nullptr;
		}
		// A file the library went on without (a schema it probed for) is no
		// longer the error of this call once it opens another.
		self.error_.clear();
		return handle.release();
	} catch (const std::exception &e) {
		self.error_ = e.what();
		return nullptr;
	} catch (...) {
		self.error_ = "Failed to open file";
		return nullptr;
	}
}

int64_t CityGMLFileAccess::Read(void *ctx, void *file, uint8_t *buf, size_t len) {
	auto &self = *static_cast<CityGMLFileAccess *>(ctx);
	try {
		// The positionless Read returns what it delivered, which may be fewer bytes
		// than asked for and is 0 only at the end.
		const auto got = static_cast<FileHandle *>(file)->Read(buf, static_cast<idx_t>(len));
		return got < 0 ? 0 : got;
	} catch (const std::exception &e) {
		self.error_ = e.what();
		return -1;
	} catch (...) {
		self.error_ = "Failed to read file";
		return -1;
	}
}

void CityGMLFileAccess::Close(void *, void *file) {
	try {
		delete static_cast<FileHandle *>(file);
	} catch (...) { // NOLINT: nothing to report a failed close to
	}
}

std::string TakeCityGMLString(char *text) {
	if (text == nullptr) {
		return std::string();
	}
	std::string owned(text);
	citygml_ffi_string_free(text);
	return owned;
}

// ============================================================
// CityGMLReader
// ============================================================

struct CityGMLReader::Session {
	explicit Session(ClientContext &context) : files(context) {
	}
	~Session() {
		citygml_ffi_reader_close(reader);
	}
	Session(const Session &) = delete;
	Session &operator=(const Session &) = delete;

	//! The error of a failed library call: what a file callback said when one failed,
	//! else what the library said.
	CityJSONError Error(char *library_error, const std::string &path) {
		auto message = TakeCityGMLString(library_error);
		auto file_error = files.TakeError();
		if (!file_error.empty()) {
			return CityJSONError::FileRead(file_error, path);
		}
		return CityJSONError::Parse(message, path);
	}

	CityGMLFileAccess files;
	citygml_io io;
	citygml_reader *reader = nullptr;
};

CityGMLReader::CityGMLReader(duckdb::ClientContext &context, const std::string &file_path, size_t sample_lines)
    : LocalCityJSONSeqReader(context, file_path, sample_lines, DeferOpen {}) {
	OpenHandle();
}

CityGMLReader::~CityGMLReader() = default;

bool CityGMLReader::IsOpen() const {
	return session_ != nullptr;
}

void CityGMLReader::OpenHandle() const {
	if (!session_) {
		auto session = std::make_unique<Session>(context_);
		session->io = session->files.Callbacks();
		char *error = nullptr;
		if (citygml_ffi_reader_open(&session->io, file_path_.c_str(), &session->reader, &error) != CITYGML_FFI_OK) {
			throw session->Error(error, file_path_);
		}
		// A schema the document names but that is not there is not a failure.
		session->files.ClearError();
		session_ = std::move(session);
	} else {
		char *error = nullptr;
		session_->files.ClearError();
		if (citygml_ffi_reader_rewind(session_->reader, &error) != CITYGML_FFI_OK) {
			throw session_->Error(error, file_path_);
		}
	}
	header_pending_ = true;
	metadata_read_ = false;
}

std::optional<std::string> CityGMLReader::NextLine() const {
	const uint8_t *data = nullptr;
	size_t len = 0;
	if (header_pending_) {
		header_pending_ = false;
		citygml_ffi_reader_header(session_->reader, &data, &len);
		return std::string(reinterpret_cast<const char *>(data), len);
	}
	char *error = nullptr;
	session_->files.ClearError();
	switch (citygml_ffi_reader_next(session_->reader, &data, &len, &error)) {
	case CITYGML_FFI_OK:
		return std::string(reinterpret_cast<const char *>(data), len);
	case CITYGML_FFI_END:
		return std::nullopt;
	default:
		throw session_->Error(error, file_path_);
	}
}

std::string CityGMLReader::Version() const {
	return citygml_ffi_reader_version(session_->reader) == 3 ? "3.0" : "2.0";
}

std::string CityGMLReader::ReadCityJSONSeqText() const {
	OpenHandle();
	std::string text;
	while (auto line = NextLine()) {
		text += *line;
		text += '\n';
	}
	// Leave the reader where a fresh one stands.
	OpenHandle();
	return text;
}

bool HasCityGMLExtension(const std::string &path) {
	auto lower = StringUtil::Lower(path);
	// A URL's query string is not part of the name.
	auto query = lower.find('?');
	if (query != std::string::npos) {
		lower.erase(query);
	}
	return StringUtil::EndsWith(lower, ".gml") || StringUtil::EndsWith(lower, ".xml");
}

bool LooksLikeXml(const std::string &content) {
	size_t at = 0;
	if (content.compare(0, 3, "\xEF\xBB\xBF") == 0) {
		at = 3;
	}
	while (at < content.size() &&
	       (content[at] == ' ' || content[at] == '\t' || content[at] == '\r' || content[at] == '\n')) {
		at++;
	}
	return at < content.size() && content[at] == '<';
}

} // namespace cityjson
} // namespace duckdb

#endif // CITYJSON_HAS_CITYGML
