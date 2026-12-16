//! The C interface the cityjson DuckDB extension reads and writes CityGML
//! through. Everything CityGML is decided in the `citygml` crates; this crate
//! only carries bytes across the language boundary.

use std::io::Cursor;
use std::panic::{AssertUnwindSafe, catch_unwind};

use citygml::Version;

/// The CityGML version of the document that starts with `len` bytes at
/// `data`: 2 for 2.0, 3 for 3.0, 0 when it is not CityGML of a version this
/// library reads.
///
/// # Safety
///
/// `data` must point to `len` readable bytes, or `len` must be 0.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn citygml_ffi_version(data: *const u8, len: usize) -> i32 {
    if data.is_null() || len == 0 {
        return 0;
    }
    // SAFETY: the caller guarantees `len` readable bytes at `data`.
    let bytes = unsafe { std::slice::from_raw_parts(data, len) };
    catch_unwind(AssertUnwindSafe(|| {
        match citygml::sniff_from(Cursor::new(bytes)) {
            Some(Version::V2_0) => 2,
            Some(Version::V3_0) => 3,
            _ => 0,
        }
    }))
    .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::citygml_ffi_version;

    fn version(text: &str) -> i32 {
        // SAFETY: a slice's pointer and length.
        unsafe { citygml_ffi_version(text.as_ptr(), text.len()) }
    }

    #[test]
    fn tells_the_versions_apart() {
        assert_eq!(
            version(
                r#"<CityModel xmlns="http://www.opengis.net/citygml/2.0"><cityObjectMember/></CityModel>"#
            ),
            2
        );
        assert_eq!(
            version(
                r#"<CityModel xmlns="http://www.opengis.net/citygml/3.0"><cityObjectMember/></CityModel>"#
            ),
            3
        );
        assert_eq!(version(r#"{"type":"CityJSON"}"#), 0);
        assert_eq!(version(""), 0);
    }
}
