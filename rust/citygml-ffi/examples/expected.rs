//! Writes the CityJSONSeq a CityGML file reads as, with the `citygml` crates
//! alone: neither this crate's interface nor the extension takes part. The SQL
//! tests compare `read_citygml` with the files this writes.
//!
//! ```sh
//! cargo run --example expected -- ../../test/data/citygml/v2/*.gml
//! ```
//!
//! writes `<name>.city.jsonl` beside each `<name>.gml`.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for input in std::env::args().skip(1).map(PathBuf::from) {
        let (header, features) = citygml::open(&input)?;
        let mut out = BufWriter::new(File::create(input.with_extension("city.jsonl"))?);
        serde_json::to_writer(&mut out, &header)?;
        out.write_all(b"\n")?;
        for feature in features {
            serde_json::to_writer(&mut out, &feature?)?;
            out.write_all(b"\n")?;
        }
        out.flush()?;
    }
    Ok(())
}
