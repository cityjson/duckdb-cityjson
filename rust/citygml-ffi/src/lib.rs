//! The C interface the cityjson DuckDB extension reads and writes CityGML
//! through. Everything CityGML is decided in the `citygml` crates; this crate
//! only carries bytes across the language boundary.
//!
//! What crosses is CityJSONSeq as text: a CityJSON header and one
//! `CityJSONFeature` at a time, each a JSON document. The extension already
//! maps those to and from its tables, so nothing about CityGML is decided on
//! its side.
//!
//! The library opens no file. It reads through [`CitygmlIo`]'s callbacks and
//! writes through [`CitygmlSink`]'s, which the extension implements on
//! DuckDB's file system.
//!
//! Every function that can fail returns a status and, on failure, sets
//! `*error` to a message to free with [`citygml_ffi_string_free`]. A panic is
//! caught at the boundary and reported the same way.

mod path;

use std::collections::BTreeMap;
use std::ffi::{CStr, CString, c_char, c_void};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use citygml::cjseq::{CityJSON, CityJSONFeature};
use citygml::{Document, FeatureReader, Source, Version, Writer, WriterOptions};

/// The call succeeded.
pub const CITYGML_FFI_OK: i32 = 0;
/// The call failed; `*error` says why.
pub const CITYGML_FFI_ERROR: i32 = -1;
/// [`citygml_ffi_reader_next`] has no more features.
pub const CITYGML_FFI_END: i32 = 1;

/// How the library reads a file. `ctx` is passed back to every callback and
/// must stay valid, with the callbacks, for as long as the reader made from
/// it.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CitygmlIo {
    pub ctx: *mut c_void,
    /// Open the file at `path` (NUL-terminated UTF-8) from its first byte.
    /// Null when it cannot be opened.
    pub open: unsafe extern "C" fn(ctx: *mut c_void, path: *const c_char) -> *mut c_void,
    /// Read up to `len` bytes into `buf`: how many were read, 0 at the end
    /// of the file, negative on failure.
    pub read:
        unsafe extern "C" fn(ctx: *mut c_void, file: *mut c_void, buf: *mut u8, len: usize) -> i64,
    /// Close a file `open` returned.
    pub close: unsafe extern "C" fn(ctx: *mut c_void, file: *mut c_void),
}

/// Where the library writes a document. `ctx` must stay valid for as long as
/// the writer made from it.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CitygmlSink {
    pub ctx: *mut c_void,
    /// Write all `len` bytes at `buf`: 0 on success, anything else on
    /// failure.
    pub write: unsafe extern "C" fn(ctx: *mut c_void, buf: *const u8, len: usize) -> i32,
}

/// A file read through [`CitygmlIo`].
struct IoFile {
    io: CitygmlIo,
    file: *mut c_void,
}

// SAFETY: the extension uses a reader from one thread at a time, and its
// callbacks do not depend on which thread calls them.
unsafe impl Send for IoFile {}

impl Read for IoFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        // SAFETY: `buf` is writable for its length; `file` came from `open`.
        let read = unsafe { (self.io.read)(self.io.ctx, self.file, buf.as_mut_ptr(), buf.len()) };
        usize::try_from(read)
            .ok()
            .filter(|read| *read <= buf.len())
            .ok_or_else(|| std::io::Error::other("the read failed"))
    }
}

impl Drop for IoFile {
    fn drop(&mut self) {
        // SAFETY: `file` came from `open` and is closed once.
        unsafe { (self.io.close)(self.io.ctx, self.file) }
    }
}

/// A document, or a file it names, read through [`CitygmlIo`].
struct IoSource {
    io: CitygmlIo,
    path: String,
}

impl IoSource {
    fn open_file(&self) -> std::io::Result<IoFile> {
        let path = CString::new(self.path.as_str())
            .map_err(|_| std::io::Error::other("the path holds a NUL byte"))?;
        // SAFETY: `path` is NUL-terminated and outlives the call.
        let file = unsafe { (self.io.open)(self.io.ctx, path.as_ptr()) };
        if file.is_null() {
            return Err(std::io::Error::other("the file could not be opened"));
        }
        Ok(IoFile { io: self.io, file })
    }
}

impl Source for IoSource {
    fn name(&self) -> String {
        self.path.clone()
    }

    fn open(&self) -> std::io::Result<Box<dyn BufRead + Send>> {
        // Each read is a call across the boundary, and on a remote file a
        // request: read in large pieces.
        Ok(Box::new(BufReader::with_capacity(
            1 << 20,
            self.open_file()?,
        )))
    }

    fn relative(&self, location: &str) -> Option<Box<dyn Source>> {
        let source = IoSource {
            io: self.io,
            path: path::join(&self.path, location),
        };
        // A file that does not open is a file that is not there.
        source.open_file().ok()?;
        Some(Box::new(source))
    }
}

/// A document written through [`CitygmlSink`].
struct SinkWrite(CitygmlSink);

impl Write for SinkWrite {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // SAFETY: `buf` is readable for its length.
        match unsafe { (self.0.write)(self.0.ctx, buf.as_ptr(), buf.len()) } {
            0 => Ok(buf.len()),
            _ => Err(std::io::Error::other("the write failed")),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A CityGML document open for reading.
pub struct CitygmlReader {
    source: IoSource,
    version: Version,
    document: Arc<Document>,
    header: CityJSON,
    header_json: String,
    features: Option<FeatureReader>,
    /// The feature [`citygml_ffi_reader_next`] last returned.
    feature_json: Vec<u8>,
}

impl CitygmlReader {
    fn open(io: CitygmlIo, path: &str) -> citygml::Result<Self> {
        let source = IoSource {
            io,
            path: path.to_owned(),
        };
        let version = citygml::sniff(&source)
            .ok_or_else(|| citygml::Error::invalid(format!("{path} is not a CityGML document")))?;
        let document = Arc::new(citygml::read_document(&source, &version)?);
        let header = citygml::header_with(&source, &document)?;
        let header_json = to_json(&header)?;
        Ok(Self {
            source,
            version,
            document,
            header,
            header_json,
            features: None,
            feature_json: Vec::new(),
        })
    }

    /// Start the features again from the first, with what the up-front pass
    /// already read.
    fn rewind(&mut self) -> citygml::Result<()> {
        self.features = Some(FeatureReader::with_document(
            &self.source,
            &self.version,
            &self.header.transform,
            self.document.clone(),
        )?);
        Ok(())
    }

    fn next(&mut self) -> citygml::Result<bool> {
        if self.features.is_none() {
            self.rewind()?;
        }
        let features = self.features.as_mut().expect("opened above");
        let Some(feature) = features.next() else {
            return Ok(false);
        };
        self.feature_json.clear();
        serde_json::to_writer(&mut self.feature_json, &feature?).map_err(json_error)?;
        Ok(true)
    }

    /// What the features read so far passed over, as JSON.
    fn report(&self) -> citygml::Result<String> {
        let mut report = BTreeMap::new();
        if let Some(features) = &self.features {
            let objects = features.objects();
            report.insert("skipped_members", objects.skipped_members().clone());
            report.insert("ade_members", objects.ade_members().clone());
            report.insert("ade_geometries", objects.ade_geometries().clone());
        }
        to_json(&report)
    }
}

/// A CityGML document open for writing.
pub struct CitygmlWriter(Writer<BufWriter<SinkWrite>>);

impl CitygmlWriter {
    fn open(
        sink: CitygmlSink,
        version: i32,
        header: &[u8],
        options: &[u8],
    ) -> citygml::Result<Self> {
        let version = match version {
            2 => Version::V2_0,
            3 => Version::V3_0,
            other => {
                return Err(citygml::Error::invalid(format!(
                    "unsupported CityGML version {other} (2 and 3 are written)"
                )));
            }
        };
        let header: CityJSON = serde_json::from_slice(header).map_err(json_error)?;
        let options = writer_options(options)?;
        let out = BufWriter::with_capacity(1 << 20, SinkWrite(sink));
        Writer::new(&version, out, &header, options).map(Self)
    }

    fn write(&mut self, feature: &[u8]) -> citygml::Result<()> {
        let feature: CityJSONFeature = serde_json::from_slice(feature).map_err(json_error)?;
        self.0.write_feature(&feature)
    }

    /// End the document: what it holds and what its version could not, as
    /// JSON.
    fn finish(self) -> citygml::Result<String> {
        let (mut out, report) = self.0.finish()?;
        out.flush()
            .map_err(|e| citygml::Error::io("cannot write the document", e))?;
        let losses: BTreeMap<&str, usize> = report.losses.iter().collect();
        to_json(&serde_json::json!({
            "features": report.features,
            "objects": report.objects,
            "losses": losses,
        }))
    }
}

/// The writer options the extension passes as a JSON object: `srs_name`
/// (text), `ade_xmlns` and `ade_schemas` (objects of text). Empty input is
/// the defaults.
fn writer_options(json: &[u8]) -> citygml::Result<WriterOptions> {
    #[derive(serde::Deserialize, Default)]
    #[serde(deny_unknown_fields)]
    struct Options {
        srs_name: Option<String>,
        #[serde(default)]
        ade_xmlns: BTreeMap<String, String>,
        #[serde(default)]
        ade_schemas: BTreeMap<String, String>,
    }
    let options: Options = if json.is_empty() {
        Options::default()
    } else {
        serde_json::from_slice(json).map_err(json_error)?
    };
    Ok(WriterOptions {
        srs_name: options.srs_name,
        ade_xmlns: options.ade_xmlns,
        ade_schemas: options.ade_schemas,
    })
}

fn to_json<T: serde::Serialize>(value: &T) -> citygml::Result<String> {
    serde_json::to_string(value).map_err(json_error)
}

fn json_error(e: serde_json::Error) -> citygml::Error {
    citygml::Error::invalid(format!("invalid CityJSON: {e}"))
}

/// Run `f`, turning its error or a panic into a status and `*error`.
fn guard(error: *mut *mut c_char, f: impl FnOnce() -> citygml::Result<i32>) -> i32 {
    let message = match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(status)) => return status,
        Ok(Err(e)) => error_chain(&e),
        Err(panic) => {
            let what = panic
                .downcast_ref::<&str>()
                .map(|s| (*s).to_owned())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown".to_owned());
            format!("internal error in the CityGML library: {what}")
        }
    };
    if !error.is_null() {
        // SAFETY: the caller passed a writable `char *`.
        unsafe { *error = into_c_string(message) };
    }
    CITYGML_FFI_ERROR
}

/// An error with what caused it.
fn error_chain(e: &dyn std::error::Error) -> String {
    let mut message = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

fn into_c_string(text: String) -> *mut c_char {
    let text = text.replace('\0', " ");
    CString::new(text).expect("no NUL left").into_raw()
}

/// The bytes a caller passed, or an empty slice for a null pointer.
///
/// # Safety
///
/// `data` must point to `len` readable bytes, or be null.
unsafe fn bytes<'a>(data: *const u8, len: usize) -> &'a [u8] {
    if data.is_null() || len == 0 {
        return &[];
    }
    // SAFETY: the caller guarantees `len` readable bytes at `data`.
    unsafe { std::slice::from_raw_parts(data, len) }
}

/// The CityGML version of the document that starts with `len` bytes at
/// `data`: 2 for 2.0, 3 for 3.0, 0 when it is not CityGML of a version this
/// library reads.
///
/// # Safety
///
/// `data` must point to `len` readable bytes, or `len` must be 0.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_version(data: *const u8, len: usize) -> i32 {
    // SAFETY: the caller's guarantee.
    let bytes = unsafe { bytes(data, len) };
    catch_unwind(AssertUnwindSafe(|| match citygml::sniff_from(bytes) {
        Some(Version::V2_0) => 2,
        Some(Version::V3_0) => 3,
        _ => 0,
    }))
    .unwrap_or(0)
}

/// Free a string this library returned.
///
/// # Safety
///
/// `text` must be null or a string this library returned, not freed before.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_string_free(text: *mut c_char) {
    if !text.is_null() {
        // SAFETY: the caller's guarantee.
        drop(unsafe { CString::from_raw(text) });
    }
}

/// Open the CityGML document at `path` through `io`, with one pass over it
/// for what its objects need from elsewhere in it. Sets `*reader`, to close
/// with [`citygml_ffi_reader_close`].
///
/// # Safety
///
/// `io` and `path` must be valid, `reader` and `error` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_reader_open(
    io: *const CitygmlIo,
    path: *const c_char,
    reader: *mut *mut CitygmlReader,
    error: *mut *mut c_char,
) -> i32 {
    guard(error, || {
        // SAFETY: the caller's guarantee.
        let (io, path) = unsafe { (*io, CStr::from_ptr(path)) };
        let path = path
            .to_str()
            .map_err(|_| citygml::Error::invalid("the path is not UTF-8"))?;
        let opened = Box::new(CitygmlReader::open(io, path)?);
        // SAFETY: the caller's guarantee.
        unsafe { *reader = Box::into_raw(opened) };
        Ok(CITYGML_FFI_OK)
    })
}

/// The document's CityGML version: 2 or 3.
///
/// # Safety
///
/// `reader` must be an open reader.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_reader_version(reader: *const CitygmlReader) -> i32 {
    // SAFETY: the caller's guarantee.
    match unsafe { &(*reader).version } {
        Version::V2_0 => 2,
        Version::V3_0 => 3,
        Version::Other(_) => 0,
    }
}

/// The document's CityJSON header: `*len` bytes of JSON at `*data`, valid
/// until the reader is closed.
///
/// # Safety
///
/// `reader` must be an open reader, `data` and `len` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_reader_header(
    reader: *const CitygmlReader,
    data: *mut *const u8,
    len: *mut usize,
) {
    // SAFETY: the caller's guarantee.
    unsafe {
        let header = &(*reader).header_json;
        *data = header.as_ptr();
        *len = header.len();
    }
}

/// Start the features again from the first.
///
/// # Safety
///
/// `reader` must be an open reader, `error` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_reader_rewind(
    reader: *mut CitygmlReader,
    error: *mut *mut c_char,
) -> i32 {
    guard(error, || {
        // SAFETY: the caller's guarantee.
        unsafe { &mut *reader }.rewind()?;
        Ok(CITYGML_FFI_OK)
    })
}

/// The next feature: [`CITYGML_FFI_OK`] with `*len` bytes of JSON at
/// `*data`, valid until the next call on this reader, or
/// [`CITYGML_FFI_END`] after the last.
///
/// # Safety
///
/// `reader` must be an open reader, `data`, `len` and `error` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_reader_next(
    reader: *mut CitygmlReader,
    data: *mut *const u8,
    len: *mut usize,
    error: *mut *mut c_char,
) -> i32 {
    guard(error, || {
        // SAFETY: the caller's guarantee.
        let reader = unsafe { &mut *reader };
        if !reader.next()? {
            return Ok(CITYGML_FFI_END);
        }
        // SAFETY: the caller's guarantee.
        unsafe {
            *data = reader.feature_json.as_ptr();
            *len = reader.feature_json.len();
        }
        Ok(CITYGML_FFI_OK)
    })
}

/// What the features read since the last rewind passed over, as a JSON
/// object of counts by element name (`skipped_members`, `ade_members`,
/// `ade_geometries`). Sets `*report`, to free with
/// [`citygml_ffi_string_free`].
///
/// # Safety
///
/// `reader` must be an open reader, `report` and `error` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_reader_report(
    reader: *const CitygmlReader,
    report: *mut *mut c_char,
    error: *mut *mut c_char,
) -> i32 {
    guard(error, || {
        // SAFETY: the caller's guarantee.
        let json = unsafe { &*reader }.report()?;
        // SAFETY: the caller's guarantee.
        unsafe { *report = into_c_string(json) };
        Ok(CITYGML_FFI_OK)
    })
}

/// Close a reader.
///
/// # Safety
///
/// `reader` must be null or an open reader, not closed before.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_reader_close(reader: *mut CitygmlReader) {
    if !reader.is_null() {
        // SAFETY: the caller's guarantee.
        let reader = unsafe { Box::from_raw(reader) };
        // A panic while closing a file must not cross the boundary.
        let _ = catch_unwind(AssertUnwindSafe(|| drop(reader)));
    }
}

/// Start a CityGML document of `version` (2 or 3) on `sink`, for the
/// features of the CityJSON header given as JSON. `options` is a JSON object
/// (`srs_name`, `ade_xmlns`, `ade_schemas`) or empty. Sets `*writer`, to end
/// with [`citygml_ffi_writer_finish`] or [`citygml_ffi_writer_abort`].
///
/// # Safety
///
/// `sink` must be valid, `header` and `options` readable for their lengths,
/// `writer` and `error` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_writer_open(
    sink: *const CitygmlSink,
    version: i32,
    header: *const u8,
    header_len: usize,
    options: *const u8,
    options_len: usize,
    writer: *mut *mut CitygmlWriter,
    error: *mut *mut c_char,
) -> i32 {
    guard(error, || {
        // SAFETY: the caller's guarantee.
        let (sink, header, options) = unsafe {
            (
                *sink,
                bytes(header, header_len),
                bytes(options, options_len),
            )
        };
        let opened = Box::new(CitygmlWriter::open(sink, version, header, options)?);
        // SAFETY: the caller's guarantee.
        unsafe { *writer = Box::into_raw(opened) };
        Ok(CITYGML_FFI_OK)
    })
}

/// Write one `CityJSONFeature` given as JSON.
///
/// # Safety
///
/// `writer` must be an open writer, `feature` readable for `len` bytes,
/// `error` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_writer_write(
    writer: *mut CitygmlWriter,
    feature: *const u8,
    len: usize,
    error: *mut *mut c_char,
) -> i32 {
    guard(error, || {
        // SAFETY: the caller's guarantee.
        unsafe { &mut *writer }.write(unsafe { bytes(feature, len) })?;
        Ok(CITYGML_FFI_OK)
    })
}

/// End the document and free the writer, whether or not this succeeds. Sets
/// `*report` to a JSON object (`features`, `objects`, and `losses`: what the
/// version could not hold, counted by description), to free with
/// [`citygml_ffi_string_free`].
///
/// # Safety
///
/// `writer` must be an open writer, not used after; `report` and `error`
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_writer_finish(
    writer: *mut CitygmlWriter,
    report: *mut *mut c_char,
    error: *mut *mut c_char,
) -> i32 {
    guard(error, || {
        // SAFETY: the caller's guarantee.
        let writer = unsafe { Box::from_raw(writer) };
        let json = writer.finish()?;
        // SAFETY: the caller's guarantee.
        unsafe { *report = into_c_string(json) };
        Ok(CITYGML_FFI_OK)
    })
}

/// Free a writer without ending its document.
///
/// # Safety
///
/// `writer` must be null or an open writer, not used after.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_writer_abort(writer: *mut CitygmlWriter) {
    if !writer.is_null() {
        // SAFETY: the caller's guarantee.
        let writer = unsafe { Box::from_raw(writer) };
        let _ = catch_unwind(AssertUnwindSafe(|| drop(writer)));
    }
}

#[cfg(test)]
mod tests;
