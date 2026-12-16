//! The interface, driven the way the extension drives it, with callbacks on
//! `std::fs`. The fixtures are the extension's (`test/data/citygml`).

use std::ffi::{CStr, CString, c_char, c_void};
use std::fs::File;
use std::io::Read;
use std::path::PathBuf;
use std::ptr::null_mut;

use super::*;

fn data(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test/data/citygml")
        .join(name)
}

const FIXTURES: [&str; 6] = [
    "v2/b1_lod2_cs_w_sem.gml",
    "v2/building_citymodel_appearance.gml",
    "v2/railway_trees_fragment.gml",
    "v3/b1_lod2_cs_w_sem.gml",
    "v3/railway_trees_fragment.gml",
    "plateau/udx/bldg/53394519_bldg_6697_op_fragment.gml",
];

/// What the callbacks count: the paths opened and the files still open.
#[derive(Default)]
struct Calls {
    opened: Vec<String>,
    open_now: usize,
}

unsafe extern "C" fn open(ctx: *mut c_void, path: *const c_char) -> *mut c_void {
    let calls = unsafe { &mut *ctx.cast::<Calls>() };
    let path = unsafe { CStr::from_ptr(path) }.to_str().unwrap();
    match File::open(path) {
        Ok(file) => {
            calls.opened.push(path.to_owned());
            calls.open_now += 1;
            Box::into_raw(Box::new(file)).cast()
        }
        Err(_) => null_mut(),
    }
}

unsafe extern "C" fn read(_: *mut c_void, file: *mut c_void, buf: *mut u8, len: usize) -> i64 {
    let file = unsafe { &mut *file.cast::<File>() };
    let buf = unsafe { std::slice::from_raw_parts_mut(buf, len) };
    file.read(buf).map_or(-1, |n| n as i64)
}

unsafe extern "C" fn close(ctx: *mut c_void, file: *mut c_void) {
    unsafe { &mut *ctx.cast::<Calls>() }.open_now -= 1;
    drop(unsafe { Box::from_raw(file.cast::<File>()) });
}

fn io(calls: &mut Calls) -> CitygmlIo {
    CitygmlIo {
        ctx: std::ptr::from_mut(calls).cast(),
        open,
        read,
        close,
    }
}

unsafe extern "C" fn write(ctx: *mut c_void, buf: *const u8, len: usize) -> i32 {
    let out = unsafe { &mut *ctx.cast::<Vec<u8>>() };
    out.extend_from_slice(unsafe { std::slice::from_raw_parts(buf, len) });
    0
}

unsafe extern "C" fn write_fails(_: *mut c_void, _: *const u8, _: usize) -> i32 {
    1
}

fn take(text: *mut c_char) -> String {
    assert!(!text.is_null());
    let owned = unsafe { CStr::from_ptr(text) }.to_str().unwrap().to_owned();
    unsafe { citygml_ffi_string_free(text) };
    owned
}

/// An open reader, closed when dropped.
struct Opened(*mut CitygmlReader);

impl Drop for Opened {
    fn drop(&mut self) {
        unsafe { citygml_ffi_reader_close(self.0) }
    }
}

impl Opened {
    fn open(calls: &mut Calls, path: &str) -> Result<Self, String> {
        let io = io(calls);
        let path = CString::new(path).unwrap();
        let (mut reader, mut error) = (null_mut(), null_mut());
        match unsafe { citygml_ffi_reader_open(&io, path.as_ptr(), &mut reader, &mut error) } {
            CITYGML_FFI_OK => Ok(Self(reader)),
            _ => Err(take(error)),
        }
    }

    fn header(&self) -> String {
        let (mut data, mut len) = (std::ptr::null(), 0);
        unsafe { citygml_ffi_reader_header(self.0, &mut data, &mut len) };
        String::from_utf8(unsafe { bytes(data, len) }.to_vec()).unwrap()
    }

    fn next(&mut self) -> Result<Option<String>, String> {
        let (mut data, mut len, mut error) = (std::ptr::null(), 0, null_mut());
        match unsafe { citygml_ffi_reader_next(self.0, &mut data, &mut len, &mut error) } {
            CITYGML_FFI_OK => Ok(Some(
                String::from_utf8(unsafe { bytes(data, len) }.to_vec()).unwrap(),
            )),
            CITYGML_FFI_END => Ok(None),
            _ => Err(take(error)),
        }
    }

    fn rest(&mut self) -> Vec<String> {
        std::iter::from_fn(|| self.next().unwrap()).collect()
    }

    fn rewind(&mut self) {
        let mut error = null_mut();
        assert_eq!(
            unsafe { citygml_ffi_reader_rewind(self.0, &mut error) },
            CITYGML_FFI_OK
        );
    }
}

/// What the crates read from the same path, with no interface in between.
fn direct(name: &str) -> (String, Vec<String>) {
    let (header, features) = citygml::open(&data(name)).unwrap();
    (
        serde_json::to_string(&header).unwrap(),
        features
            .map(|f| serde_json::to_string(&f.unwrap()).unwrap())
            .collect(),
    )
}

#[test]
fn the_interface_reads_what_the_crates_read() {
    for name in FIXTURES {
        let mut calls = Calls::default();
        let mut reader = Opened::open(&mut calls, data(name).to_str().unwrap()).unwrap();
        let (header, features) = direct(name);
        assert!(!features.is_empty(), "{name}");
        assert_eq!(reader.header(), header, "{name}");
        assert_eq!(reader.rest(), features, "{name}");
        // The end is the end however often it is asked.
        assert_eq!(reader.next().unwrap(), None, "{name}");
        drop(reader);
        assert_eq!(calls.open_now, 0, "{name}: every file is closed");
    }
}

#[test]
fn a_rewind_starts_again_without_another_pass_for_the_document() {
    let name = "v2/railway_trees_fragment.gml";
    let mut calls = Calls::default();
    let mut reader = Opened::open(&mut calls, data(name).to_str().unwrap()).unwrap();
    let first: Vec<String> = (0..3).map(|_| reader.next().unwrap().unwrap()).collect();
    let opened_before = calls.opened.len();
    reader.rewind();
    assert_eq!(calls.opened.len(), opened_before + 1, "one open per pass");
    let all = reader.rest();
    assert_eq!(all[..3], first[..]);
    assert_eq!(all, direct(name).1);
}

#[test]
fn an_ade_schema_beside_the_document_is_read_through_the_callbacks() {
    let name = "plateau/udx/bldg/53394519_bldg_6697_op_fragment.gml";
    let mut calls = Calls::default();
    let reader = Opened::open(&mut calls, data(name).to_str().unwrap()).unwrap();
    drop(reader);
    assert!(
        calls
            .opened
            .iter()
            .any(|path| path.ends_with("plateau/schemas/iur/uro/3.2/urbanObject.xsd")),
        "{:?}",
        calls.opened
    );
}

#[test]
fn what_is_not_citygml_is_refused_with_a_message() {
    let mut calls = Calls::default();
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let error = Opened::open(&mut calls, manifest).err().unwrap();
    assert!(error.contains("is not a CityGML document"), "{error}");
    let error = Opened::open(&mut calls, "no/such/file.gml").err().unwrap();
    assert!(error.contains("no/such/file.gml"), "{error}");
    assert_eq!(calls.open_now, 0);
}

/// Write `name`'s features as `version` through the interface.
fn write_as(name: &str, version: i32) -> (Vec<u8>, serde_json::Value) {
    let (header, features) = direct(name);
    let mut out: Vec<u8> = Vec::new();
    let sink = CitygmlSink {
        ctx: std::ptr::from_mut(&mut out).cast(),
        write,
    };
    let (mut writer, mut error) = (null_mut(), null_mut());
    let status = unsafe {
        citygml_ffi_writer_open(
            &sink,
            version,
            header.as_ptr(),
            header.len(),
            std::ptr::null(),
            0,
            &mut writer,
            &mut error,
        )
    };
    assert_eq!(status, CITYGML_FFI_OK);
    for feature in &features {
        let status = unsafe {
            citygml_ffi_writer_write(writer, feature.as_ptr(), feature.len(), &mut error)
        };
        assert_eq!(status, CITYGML_FFI_OK);
    }
    let mut report = null_mut();
    let status = unsafe { citygml_ffi_writer_finish(writer, &mut report, &mut error) };
    assert_eq!(status, CITYGML_FFI_OK);
    (out, serde_json::from_str(&take(report)).unwrap())
}

#[test]
fn the_interface_writes_what_the_crates_write() {
    for name in ["v2/b1_lod2_cs_w_sem.gml", "v3/railway_trees_fragment.gml"] {
        for (number, version) in [(2, Version::V2_0), (3, Version::V3_0)] {
            let (out, report) = write_as(name, number);

            let (header, features) = citygml::open(&data(name)).unwrap();
            let mut writer =
                Writer::new(&version, Vec::new(), &header, WriterOptions::default()).unwrap();
            for feature in features {
                writer.write_feature(&feature.unwrap()).unwrap();
            }
            let (expected, expected_report) = writer.finish().unwrap();

            assert_eq!(out, expected, "{name} as {number}");
            assert_eq!(
                unsafe { citygml_ffi_version(out.as_ptr(), out.len()) },
                number
            );
            assert_eq!(report["features"], expected_report.features);
            assert_eq!(report["objects"], expected_report.objects);
            assert_eq!(
                report["losses"].as_object().unwrap().len(),
                expected_report.losses.iter().count()
            );
        }
    }
}

#[test]
fn a_writer_reports_a_bad_feature_an_unknown_option_and_a_failed_write() {
    let (header, _) = direct("v2/b1_lod2_cs_w_sem.gml");
    let mut out: Vec<u8> = Vec::new();
    let open = |sink: &CitygmlSink, version: i32, options: &str| {
        let (mut writer, mut error) = (null_mut(), null_mut());
        let status = unsafe {
            citygml_ffi_writer_open(
                sink,
                version,
                header.as_ptr(),
                header.len(),
                options.as_ptr(),
                options.len(),
                &mut writer,
                &mut error,
            )
        };
        if status == CITYGML_FFI_OK {
            Ok(writer)
        } else {
            Err(take(error))
        }
    };
    let sink = CitygmlSink {
        ctx: std::ptr::from_mut(&mut out).cast(),
        write,
    };
    assert!(open(&sink, 1, "").err().unwrap().contains("version 1"));
    let unknown = open(&sink, 2, r#"{"srsname":"x"}"#).err().unwrap();
    assert!(unknown.contains("srsname"), "{unknown}");

    let writer = open(&sink, 2, r#"{"srs_name":"EPSG:7415"}"#).unwrap();
    let mut error = null_mut();
    let bad = "not json";
    let status = unsafe { citygml_ffi_writer_write(writer, bad.as_ptr(), bad.len(), &mut error) };
    assert_eq!(status, CITYGML_FFI_ERROR);
    assert!(take(error).contains("invalid CityJSON"));
    unsafe { citygml_ffi_writer_abort(writer) };

    let failing = CitygmlSink {
        ctx: null_mut(),
        write: write_fails,
    };
    let writer = open(&failing, 2, "").unwrap();
    let (mut report, mut error) = (null_mut(), null_mut());
    let status = unsafe { citygml_ffi_writer_finish(writer, &mut report, &mut error) };
    assert_eq!(status, CITYGML_FFI_ERROR);
    assert!(!take(error).is_empty());
}

#[test]
fn the_version_of_a_document_given_as_bytes() {
    let version = |text: &str| unsafe { citygml_ffi_version(text.as_ptr(), text.len()) };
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
