## cityparquet_rs_minimal/

A CityParquet package written by the reference implementation (cityparquet-rs, monorepo
commit f9e0374) from `lod3_railway.city.json`: `cityparquet convert lod3_railway.city.json
-o OUT --lod0`. It exists so the package-layer tests read files this extension did not
produce: a reader and writer that agree on a wrong encoding pass every assertion made
against each other.

Trimmed to the `building`, `bridge`, `vegetation` and `generics` object tables and all
three sidecars (`materials`, `textures`, `implicit_geometries`) -- the full conversion
also writes `city_furniture`, `relief`, `transportation`, `tunnel` and `water_body` --
with `metadata.json`'s `assets` cut to match; nothing else is edited. `generics` is kept
because it holds the CityObjectGroup the vegetation objects belong to. `--lod0` gives
`building` a GeoParquet-legal `geometry_lod0_0`, which DuckDB reads as `GEOMETRY`. The
`other` and `surfaces` columns carry the Parquet JSON logical type; the
`material_lod*` / `texture_lod*` columns are the specification's typed MAPs, flat per WKB
face, which is what `cityparquet_rs_appearance.test` pins. `cityparquet validate` reports
no error and no warning on it.

## address_location.city.jsonl

One real 3D Helsinki building (a CityJSONSeq header and one feature, copied from
cityparquet-rs's `crates/core/tests/data/`) whose `address` member was filled in by
hand, because the published Helsinki data spells its address members `Country` /
`Locality` / `ThoroughfareName` and so exercises none of the recognised vocabulary. The
first address carries every recognised member and a `location` MultiPoint over vertices
0 and 4; the second only `locality`, plus a differently cased `Locality` and an `id`,
neither of which maps. `cityjson_address.test` reads and writes it.

## railway_vegetation.city.json

`lod3_railway.city.json` (the CityGML LoD3 railway sample, as cityparquet-rs fetches it
into `tests/fixtures/`) cut down to the objects with implicit geometry: its 15
SolitaryVegetationObjects, each one `GeometryInstance` of one of the three geometry
templates, and the CityObjectGroup whose children 14 of them are. The header,
`transform`, `metadata`, `geometry-templates` and the appearance `materials` and
`textures` are unchanged; `vertices` keeps only the 15 reference points and
`vertices-texture` only the UVs the templates use, both re-indexed in first-use order
(the templates' texture rings re-pointed to match). `cityjson_implicit_geometry.test`
reads it.

## degenerate_rings.city.jsonl + degenerate_rings_appearance.city.jsonl

Real objects with rings cut short by hand, for the readers' drop of rings that cannot
form a closed WKB ring (`cityjson_degenerate_rings.test`); no published dataset at hand
carries one. `degenerate_rings.city.jsonl` is `delft_subset.city.jsonl`'s header and
first feature, with face 1 of the BuildingPart's LoD 2.2 `Solid` (a `WallSurface`) cut
to its first two vertices. `degenerate_rings_appearance.city.jsonl` is
`railway_appearance.city.jsonl` with the textured Bridge's surface 0 exterior ring, the
materialled CityFurniture's surface 1 exterior ring and its surface 46 interior ring
(16 vertices) each cut to their first two vertices. Everything else is unchanged.

## cityparquet_rs_delft/

`delft_subset.city.jsonl` as cityparquet-rs (monorepo commit f9e0374) writes it:
`cityparquet convert delft_subset.city.jsonl -o OUT --lod0 --ordering hilbert`,
unedited. The destination of `cityparquet_append.test`'s Delft append -- a package this
extension did not write, in the shape the database benchmark appends into.

## railway_append.city.jsonl

Appearance-bearing and implicit-geometry objects of `lod3_railway.city.json` to append to
`cityparquet_rs_minimal/`, every id (and every `parents` / `children` entry) suffixed
`-appended` so none collides: `railway_appearance.city.jsonl`'s textured Bridge and
materialled CityFurniture, unchanged otherwise, then two features holding the 15
implicit-geometry objects and their CityObjectGroup, each with the reference points it
uses as its own `vertices`. The header is `railway_appearance.city.jsonl`'s, with
`lod3_railway`'s own `geometry-templates` and appearance `materials` / `textures`, and a
`vertices-texture` cut to the UVs the templates use (re-indexed in first-use order, the
templates' texture rings re-pointed to match).

## textured_holes.city.json + degenerate_rings_texture.city.json

`lod3_railway.city.json` cut down to one Building, `GMLID_BUI130363_1235_6047`: 19
textured `MultiSurface` surfaces, surface 0 an exterior ring with one hole and surface 4
one with two. Its vertices and the UVs it uses are re-indexed in first-use order, the
appearance `materials` and `textures` arrays kept whole. `degenerate_rings_texture` is
the same object with surface 0's hole and surface 4's exterior ring cut to their first
two vertices, for `cityjson_degenerate_rings.test`'s ring-level texture check.

## footprint_outlines.city.jsonl

`delft_subset.city.jsonl`'s header and first two features, with each Building's LoD0
footprint (a `MultiSurface`) turned into its outlines -- every surface's exterior ring,
closed, as one `MultiLineString` -- and its semantics dropped; the BuildingParts are
unchanged. No published fixture at hand carries a `MultiLineString`, the one CityJSON
geometry type whose CityGML CM name (`MultiCurve`) differs; `cityjson_multicurve.test`
reads it.

## delft_append.city.jsonl

One 3DBAG feature -- a Building and its BuildingPart, ids suffixed `-appended` --
as a CityJSONSeq with a header declaring EPSG:7415 and no appearance. It is the
append input the CityParquet monorepo's database benchmark derives from the 3DBAG
corpus for its `append-object` scenario, copied unchanged, so it was not produced
by this extension. Its CRS matches `delft_subset.city.jsonl`'s and none of its ids
occurs there, so it appends cleanly to a package built from that file.

## obj/

Hand-written Wavefront OBJ fixtures for `read_obj`. `cube.obj` + `cube.mtl` is a closed
unit cube (one `o`, three `g`/`usemtl` semantic groups, one textured plain material,
one face with negative indices, one `v` with a `w` component) followed by an open slab
that inherits the cube's last `g`/`usemtl` state -- OBJ state persists across `o`, and
the fixture pins that. `open_roof.obj` has no `o` line and no materials.
`continuation.obj` ends a `v` line with a backslash, which continues it on the next
line -- one triangle, not two vertices and a stray coordinate. The expected values in
the tests are derived by hand from these files, not from the reader.

## holed_face.city.json

A hand-written LoD 2.2 `MultiSurface` for the `COPY ... (FORMAT obj)` tests: one roof
face carrying an inner ring (wound opposite the outer, as CityJSON requires) plus a
plain wall face, over twelve vertices of which two are duplicates the wall shares with
the roof. Every expectation in `copy_obj.test` -- ten `v` lines, the eight roof
triangles, `f 9 10 2 1` for the wall, `# origin 84500 446300 0` -- is derived by hand
from these coordinates.

## solid_material.city.json

A hand-written unit-cube `Solid` (one shell, six faces) with `RoofSurface` /
`WallSurface` / `GroundSurface` semantics and three materials of distinct
`diffuseColor`. It exists so `copy_obj.test` can pin that a Solid's material cell is
honoured in both shapes it reaches the mesh writers in: the reader's CityJSON-NESTED
`values` (one list per shell) and the spec's FLAT `values` (one id per WKB face), the
latter substituted with a SQL `REPLACE` so no reader produced it.

## null_lead_texture.city.json

A hand-written LoD 2.2 `MultiSurface` of two disjoint unit squares whose texture
`values` are `[null, [[0, 0, 1, 2, 3]]]`: the first face carries no texture, the second
a full ring of UV indices. It exists so `copy_obj.test` can pin that a cell's shape is
measured from the first entry that carries something -- measuring from the leading
`null` classifies the cell as a shape it is not, and the geometry loses its appearance
without a warning. The image it names (`brick.png`) is deliberately not on disk: the
`vt` and `f v/vt` lines are what the test is about, not `map_Kd`.

## solid_null_first_face.city.json

A hand-written unit-cube `Solid` (one shell, six faces) whose texture `values` is
`[[[null], [[0, 0, 1, 2, 3]], [[null]], [[null]], [[null]], [[null]]]]`: the first face
carries no texture -- spelled `[null]`, not the bare `null` `null_lead_texture.city.json`
uses -- the second a full ring of UV indices, and the remaining four are `[[null]]`. It
exists so `copy_obj.test` can pin that "carries nothing" is recursive: an all-null
substructure reads the same as a bare `null` at every level `FirstMeasurable` measures
from, not only the outermost. The image it names (`brick.png`) is deliberately not on
disk.

## duplicate_material_name.city.json

A hand-written LoD 2.2 `MultiSurface` of two disjoint unit squares, one material each,
where both materials are named `brick` and differ only in `diffuseColor`. It exists so
`copy_obj.test` can pin the `_<id>` suffix: a `.mtl` entry is keyed by identity, not by
the name it renders to, so the second material gets `newmtl brick_1` rather than
overwriting the first.

## solid_texture.city.json

The same unit-cube `Solid` as `solid_material.city.json`, textured instead: one PNG
texture and a four-pair `vertices-texture` pool, with every one of the six faces
carrying the same UV ring. It exists so `copy_obj.test` can pin that a *texture* cell
is honoured in both shapes it reaches the mesh writers in -- the reader's per-shell
`values` and the spec's per-WKB-face one, which for a texture nest one level deeper
than a material's. The image it names is deliberately not on disk: the `vt` and
`f v/vt` lines are the point, not `map_Kd`.

## quad_texture.city.json + quad_texture.png

One textured `MultiSurface` quad whose four `vertices-texture` pairs
(`[0.1, 0.2]`, `[0.9, 0.2]`, `[0.9, 0.7]`, `[0.1, 0.7]`) are **not** symmetric under
`v -> 1 - v`. Every other textured fixture's UV pool is the unit square, which that
flip maps onto itself, so none of them can tell a glTF writer that flips the V axis
from one that does not. `copy_gltf.test` reads the `TEXCOORD_0` bytes out of the
`.bin` and compares them against the float32 pair it expects. `quad_texture.png` is a
real 1x1 PNG and is on disk beside the fixture, because the flip is only written for
a face whose texture image could actually be loaded.

## helsinki_tex_uv_count.city.jsonl

Copied unchanged from cityparquet-rs's `crates/core/tests/data/`: the header line and
three features (lines 16875, 16509 and 43164) of the real Helsinki textured CityJSONSeq
(`Helsinki_tex.city.jsonl`, City of Helsinki, CC BY 4.0), each with one textured LoD2
roof ring of four UVs. `BID_087ea02f…`'s ring `[0, 2, 4, 6, 0]` is explicitly closed, so
its four UVs are one per vertex; `BID_e47016b2…`'s `[0, 4, 4, 6, 1]` repeats a vertex in
place and `BID_ce1e6c36…`'s `[0, 4, 6, 8, 1]` has five distinct vertices, so both are
one UV short. `cityjson_texture_closed_ring.test` reads it, and
`cityparquet_json_attribute.test` inserts it for its `Integrate_LoD[1]` objects.

## cityparquet_rs_helsinki/

`address_location.city.jsonl` as cityparquet-rs (monorepo commit 9e5de83) writes it:
`cityparquet convert address_location.city.jsonl -o OUT`, unedited. Its Helsinki
attribute `ID` is a column of its own beside the reserved `id`, unescaped, which the
specification makes invalid input (a colliding attribute is the column `_ID`) and a
case-insensitive DuckDB cannot hold as two columns. `cityjson_reserved_escape.test` checks
that `cityparquet_read` refuses it.

## zurich_interleaved.city.json

Four City Objects of
<https://3d.bk.tudelft.nl/opendata/cityjson/3dcities/v2.0/Zurich_Building_LoD2_V10.city.json>:
two Buildings, `UUID_654bb986-…` and `UUID_ea730f61-…`, and their one BuildingPart
each, in the document's own order. `type`, `version`, `transform`
and `metadata` are unchanged; the `extensions` and `+metadata-extended` members are
left out, and `vertices` keeps only the 36 the four objects use, re-indexed in
first-use order. The reader returns them part of one Building, both Buildings, part of
the other, so each feature's rows are split in table order; in the full dataset the two
Buildings' centres share a Hilbert cell. `cityparquet_hilbert_order.test` writes it.

## railway_appearance.fcb

`railway_appearance.city.jsonl` as FlatCityBuf's reference writer serialises it: `fcb ser
railway_appearance.city.jsonl railway_appearance.fcb` with the `fcb` CLI 0.7.8 (fcb_core),
unedited. Each feature keeps its own `materials` and `textures` under feature-local
indices, so a feature's texture `0` is not the dataset's texture `0`;
`cityparquet_insert_flatcitybuf_appearance.test` reads it.

## noise_data.city.json + cityparquet_rs_noise/

`noise_data.city.json` is the Noise Extension example of the cityjson.org Extension
tutorial, unedited: a CityFurniture bench whose two children are
`+NoiseCityFurnitureSegment`s, a class the Extension declares specialising no CityGML
class. `cityparquet_rs_noise/` is the package cityparquet-rs (monorepo `b7107d5`) writes
from it, `cityparquet convert noise_data.city.json -o OUT`, unedited: the segments are in
`noise.parquet`, the extension's own file. `cityparquet_extension_file.test` reads both.

## extension_own_file.city.json + extension_specialised.city.json

Hand-made. `extension_own_file.city.json` holds one `+ThermalZone` of the Energy
extension, a class whose name is no core class. `extension_specialised.city.json` is the
same file with the extension's declaration carrying an `extraCityObjects` schema for
`+ThermalZone` whose `allOf` refers to `cityobjects.schema.json#/_AbstractBuilding`.

## citygml/

CityGML 2.0 and 3.0 documents, each with the CityJSONSeq the `citygml` crates read it
as beside it (`<name>.city.jsonl`). `rust/citygml-ffi/examples/expected.rs` writes those
with the crates alone, so neither the C interface nor this extension takes part in the
files `citygml_read.test` compares `read_citygml` against.

The documents are the test files of the `citygml2` and `citygml3` crates (cityparquet,
`lib/citygml-rs/crates/*/tests/data/`):

- `v2/b1_lod2_cs_w_sem.gml`: libcitygml's sample of a building whose LoD 2
  CompositeSolid is tagged by xlinked boundary surfaces.
- `v2/building_citymodel_appearance.gml`: hand-written, a building whose material and
  texture are declared at the CityModel level, after the building.
- `v2/railway_trees_fragment.gml`: what `citygml-tools from-cityjson` (citygml-tools
  2.5.0) writes from cityjson.org's LoD 3 Railway (after the KIT/IAI Railway reference
  dataset, free for unrestricted use), cut to the CityObjectGroup, the fifteen trees
  whose `ImplicitGeometry`s place three relative geometries, and the CityModel-level
  appearance.
- `v3/`: `citygml-tools upgrade -l -s -r` on the two `v2` files of the same name.
- `plateau/udx/bldg/53394519_bldg_6697_op_fragment.gml`: the root element, the
  envelope and the first three `cityObjectMember`s of the building file of PLATEAU
  Chiyoda-ku 2025 (`13101_chiyoda-ku_pref_2025_citygml_1_op`), at the path the archive
  gives it, with the i-UR ADE schema it names by a relative path
  (`plateau/schemas/iur/uro/3.2/urbanObject.xsd`). MLIT, under the
  [PLATEAU site policy](https://www.mlit.go.jp/plateau/site-policy/), which is
  compatible with CC BY 4.0.

## generic_attributes.city.json

Hand-made. One `GenericCityObject` with one LoD 1 triangle and one attribute of each kind
the stac-city3d v0.2.0 schema names: a string, a decimal and an integer number, a
boolean, a date string, a list and an object. The readers type them VARCHAR, DOUBLE,
BIGINT, BOOLEAN, DATE, VARCHAR[] and JSON. `cityparquet_stac_item.test` writes it to a
package and checks the STAC Item against that schema.
