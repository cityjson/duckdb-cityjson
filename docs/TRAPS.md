# Traps

Things that are costly to rediscover. Read the section for a layer before changing it.

Behaviour lives in [FUNCTIONS.md](FUNCTIONS.md), architecture in
[DESIGN_DOC.md](DESIGN_DOC.md), working agreements in [../CLAUDE.md](../CLAUDE.md).

## Registration and `duckdb_functions()`

Every scalar, table and pragma function is registered through `RegisterDocumented`
(`src/include/cityjson/function_docs.hpp`) with a `FunctionDoc`: its positional
parameter names, a one-sentence description, one example and a category or two. That
is what `duckdb_functions()` reports, and it is the only documentation an agent on a SQL
connection can reach. `test/sql/function_descriptions.test` fails for a function
registered without one under the extension's name prefixes (and must be told about
any new family outside them).

- **The bare `loader.RegisterFunction(fn)` overloads carry no description.** The
  `Create*FunctionInfo` overloads do, but default to `ERROR_ON_CONFLICT` where the bare
  ones set `ALTER_ON_CONFLICT`; the helper sets it for scalars and tables.
- **Pragmas have no documented overload.** `ExtensionLoader` takes only a
  `PragmaFunction` or `PragmaFunctionSet`, so the helper builds the
  `CreatePragmaFunctionInfo` and calls the system catalog's `CreatePragmaFunction`
  itself, as `extension_loader.cpp` does, keeping its `ERROR_ON_CONFLICT`.
- **`duckdb_functions()` reads parameter names from the signature**, not from the
  description: the positional parameters first, then the named parameters a table or
  pragma function declares as its `options` kwargs (`WithTypedKwargs`). A
  description's `parameter_names` are used only when their count differs from that
  list, so they are a fallback, never the source.
- **A type-only constructor declares positional-only parameters named `col<N>`.**
  `SetName` keeps that kind, so the name shows in `duckdb_functions()` while a call by
  name (`f(wkb := x)`) still fails to bind. The helper replaces each positional
  parameter with a `STANDARD` `FunctionParameter` carrying the documented name, which
  accepts its argument by position or by name.
- **Named parameters of a table or pragma function are kwargs.** Declare them inside
  `GetSignature().WithTypedKwargs("options", …)`; a call that leaves one out does not
  pass it, so the bind's `named_parameters` holds only what the caller wrote.
- **A scalar that throws must be registered fallible.** DuckDB turns an error thrown
  from a function not marked `SetFallible()` into an internal error, which invalidates
  the connection. The helper marks every scalar fallible, since every one here parses
  or validates its input.
- **`parameter_types` stays empty.** A single description with no types matches every
  overload, the `ANY`-typed appearance-cell functions included.
- **`COPY` functions have no description slot.** The `cityjson`, `cityjsonseq`,
  `flatcitybuf`, `obj`, `gltf` and `glb` formats are documented only in FUNCTIONS.md.

## Generated SQL and the pragma layer

The package-mutation functions are `PragmaFunction`s registered with a
`pragma_query_t`: the function *returns SQL text*, which DuckDB parses and runs in place
of the pragma, inside the caller's transaction
(`duckdb/src/planner/statement_preprocessor.cpp`, `TryReparsePragma`). Atomicity is
DuckDB's; the extension only generates text.

- **A pragma expands when it runs, before its own generated SQL does.** Each pragma in a
  submitted script sees what the statements before it did, but a generator never sees
  the effects of the SQL it is generating: a table its script creates or alters is
  still absent, or still in its old shape, when the generator reads the catalog. Hand
  such a table's columns forward (`PendingTable`) rather than looking them up, and defer
  anything that depends on row data into the generated SQL.
- **Generated SQL may return rows only from its last statement.** DuckDB refuses a
  statement that expands into a row-returning statement followed by others ("cannot be
  served as one result"). A precondition guard that is a bare `SELECT error(...)` is
  such a statement, so guards run as `CREATE OR REPLACE TEMP TABLE __cp_check AS
  SELECT ...` (`CHECK_STATEMENT` in `cityparquet_sql_common.hpp`), which raises the same
  error and returns nothing. A script that runs guards ends with `CHECK_CLEANUP`, so the
  table does not outlive it. Its one column is NULL-typed, because `error()` returns
  `NULL`; nothing reads it.
- **Generated SQL cannot contain a transaction statement.** The expansion runs as one
  query inside the caller's transaction, and DuckDB rejects a `BEGIN` or `COMMIT` in it.
- **A PRAGMA cannot be a subquery.** `FROM (PRAGMA x)` is a parser error, so
  result-returning pragmas materialise a temp table and select from it.
- **PRAGMA named parameters use `=`, not `:=`**
  (`duckdb/src/parser/peg/transformer/transform_pragma.cpp`, `TransformPragmaFunction`).
- **No subqueries inside lambda bodies.** `list_filter(l, lambda x: x IN (SELECT ...))` is
  rejected; hoist the set into a session variable and use
  `list_contains(getvariable(...), x)`.
- **The `JSON` type name and `json_extract` are unavailable.** They live in the `json`
  extension, which this one does not require: `CAST(x AS JSON)` fails to bind. The
  readers carry JSON as `VARCHAR`, parsed in C++ with the vendored nlohmann::json; in
  tests, match with `LIKE`. The JSON *type* itself is core (`LogicalType::JSON()`, a
  `VARCHAR` with an alias), so `cityparquet_json` returns it and `cityparquet_write`
  declares `other` / `surfaces` with it. That makes a package read back from disk hold
  `JSON` columns, which text functions (`LIKE`, `regexp_matches`, a `VARCHAR`
  parameter) refuse to bind without the `json` extension's implicit cast. Generated SQL
  that applies one to `surfaces` or `other` must `CAST(... AS VARCHAR)` first (an
  explicit cast needs no extension), and a type comparison must go through
  `WithoutJsonAlias` -- `STRUCT(surfaces JSON)` and `STRUCT(surfaces VARCHAR)` are the
  same column, and `WidenedType` would otherwise refuse an insert into a read package.
  An attribute column whose values are objects is the exception: its JSON-ness has no
  name to ride on, so the readers type it `JSON`. Generated SQL names that type
  `CITYPARQUET_JSON` (`SqlTypeName`), an alias the extension registers, because the
  name `JSON` belongs to the `json` extension; and for an attribute, JSON against
  VARCHAR is a real difference — an object against a string — that `WidenedType`
  resolves to `JSON`, encoding the other side with `cityparquet_to_json`.
- **`parquet_kv_metadata` returns BLOB.** Use `decode(value)`, not `value::VARCHAR` —
  the cast escapes bytes and the JSON no longer parses.
- **`StringUtil::Join` takes `duckdb::vector`**, which `std::vector` does not convert to.
- **Quote with `SQLString::ToString` (literals) and `SQLIdentifier::ToString`
  (identifiers)**, wrapped as `Literal` / `Quoted` in `cityparquet_sql_common.hpp`.
  Constructing an `SQLString` only wraps the text; the static `ToString` is what quotes
  and escapes it.
- **Never re-derive what the reader emits.** A generator needing the incoming column list
  calls `InferCityJSONColumns` / `InspectCityJSONSource` (`bind_function.cpp`) — the same
  inference the bind runs. Reconstructing it from `GetDefinedColumns` +
  `InferAttributeColumns` + `InferGeometryColumns` gives a different answer, and the
  generated SQL then names a column the staged relation does not have.
- **`INSERT ... BY NAME` is not symmetric.** An unmatched *destination* column is left
  NULL, but a *source* column with no destination match is a binder error. Schema
  evolution must run over sidecars too, not only module tables — `implicit_geometries`
  carries per-LoD columns, so its shape varies by file.
- **`bbox` is always present from this extension's own readers, but not from every
  table.** A source with only implicit geometry produces no `geometry_lod*` columns,
  but `bbox` is unconditional regardless (spec 02-object-table-schema.mdx, like
  `address`/`implicit_geometry`). A hand-rolled or foreign table can still lack it, so anything
  generating `UPDATE ... SET bbox` must check the column exists rather than assume a
  table this extension wrote.
- **An extension declaration is not a CRS statement.** The insert pragmas record a
  source's `city.extensions` in the bookkeeping `city` of every object table, including
  a package that has never been written and so had no footer at all. Such a `city`
  carries no `version` and no `crs`, and `CrsStatedExpr` counts only a footer that
  carries one of them -- counting any non-NULL `city` would turn "states nothing" into
  "states unknown" and refuse the next insert of a georeferenced source.
- **Extension names are rewritten in the staged relation, not in the reader.** The
  readers speak CityJSON, `+` included, on every path (materialised, streaming,
  FlatCityBuf's selective decode). `insert_cityjson` renames `+` attribute columns with
  `ALTER TABLE ... RENAME COLUMN` on the staged temp table, rewrites `object_type` in the
  staging `REPLACE`, and rewrites surface types with
  `cityparquet_prefix_surface_types` -- and renames `facts.columns` to match, so every
  generated `ALTER` on the destination names the staged column. Checks that depend on
  what the destination already declares are generated, not decided: the declaration is
  row data.
- **`cityparquet_write` is a table function, not a pragma.** `KV_METADATA` accepts
  `getvariable()` (so a footer *value* can be computed in generated SQL) but cannot omit a
  *key*: a NULL value writes the literal string `"NULL"`. A solid-only table must write no
  `geo` key at all, legality is data-dependent, and SQL cannot branch the shape of a
  `COPY` — so the metadata is assembled in C++, at the cost of running on an internal
  connection and seeing only committed state.

### ODR link traps

Binding a *reference* to a `static constexpr` member emits a comdat definition that
collides with DuckDB's strong one.

- Write `LogicalType(LogicalTypeId::DOUBLE)`, not `LogicalType::DOUBLE`, in `emplace_back`.
- Use the non-templated `Catalog::GetEntry(context, CatalogType::TABLE_ENTRY, ...)`, not
  `Catalog::GetEntry<TableCatalogEntry>`, which ODR-uses `TableCatalogEntry::Name`.
- Use the scalar `FileOpenFlags::FILE_FLAGS_READ`, as `duckdb_fs_range_reader.cpp` does.

### Diagnostics

`DUCKDB_LOG_WARNING(context, …)` (`duckdb/logging/logger.hpp`) is the only user-visible
warning channel. The CLI enables logging at `WARNING` with its own storage and prints it;
a test asserts it with `SET enable_logging = true; SET logging_level = 'WARNING';` and a
query on `duckdb_logs`, whose in-memory storage the CLI replaces — the two views are not
interchangeable. The package writer's result rows are a file inventory, not a report.

### JSON nesting depth

Every JSON text this extension parses -- a CityJSON file or line, a cell, a Parquet
footer -- goes through `json_utils::ParseJson` / `ParseJsonFile`, or calls
`json_utils::CheckJsonDepth` first, which refuses nesting deeper than
`MAX_JSON_DEPTH` (256). nlohmann parses and destroys iteratively, but copies and
`dump()`s recursively, so a valid text nested a million levels deep crashes the
process at the first copy. A bare `json::parse` on input is therefore a bug. The
FlatCityBuf library's own decode of an attribute's JSON payload is outside this guard
(the selective path, `fcb_selective_convert.cpp`, is inside it).

## CRS

- **The footer's `crs` is tri-state, and absent is not "unknown".** GeoParquet's
  convention, which CityParquet adopts (spec `05-metadata.mdx`, "CRS rules"): a PROJJSON
  object means known; explicit `null` means the file holds CRS-bearing coordinates whose
  CRS is unknown or unresolvable; **absent means OGC:CRS84**. The key may be omitted only
  by a file with no CRS-bearing coordinate at all — the sidecars, since relative geometries
  are in local, unplaced coordinates. Both writers always emit the key for an object
  table, mirror the same value onto every `city.columns[]` / `geo.columns[]` entry, and
  never guess. An unresolvable CRS is a warning; only an explicitly supplied `crs =>` that
  cannot be resolved throws.
- **`cityparquet_city_field` maps both absent and null to SQL NULL**, so a missing footer
  and one declaring `"crs": null` look identical through it. `insert_cityjson` tells them
  apart by counting **object-table** footers separately (`role = 'object' AND city IS NOT
  NULL`), because only the latter is a stated unknown.
- **Comparing a CRS means comparing PROJJSON with PROJJSON.** A footer holds PROJJSON; a
  CityJSON source holds a `metadata.referenceSystem` URL. `insert_cityjson` resolves the
  source through `ProjjsonForReferenceSystem` and re-dumps it so both sides are the same
  canonical text — nlohmann orders object keys one way. Comparing the two raw makes every
  insert into a known-CRS package a bogus mismatch.
- **The one-CRS-per-package precondition is shared.** `DeclaredCrsExpr` / `CrsStatedExpr`
  / `OneCrsPerPackageSQL` / `CrsPreconditionSQL` in `cityparquet_sql_common` serve both
  `insert_cityjson` and `cityparquet_merge`; keep them there rather than growing a second
  reading. Read the declared CRS **only from object-table footers that declare one**: a
  sidecar carries no `crs` key, so a `DISTINCT` spanning every footer answers an ordinary
  package with two rows and the scalar subquery dies with "More than one row returned by a
  subquery" — a CRS bug whose message never mentions CRSs. Then apply the tri-state rule:
  known vs known compares, known vs unknown is refused **either way round** (an unknown
  cannot be shown to be the package's one CRS), unknown vs unknown passes, and a side
  whose footers are missing states nothing and is not checked.

## Scan: appearance columns

- **The scan writes appearance cells value-at-a-time.** `material_lod*` /
  `texture_lod*` go through `Value::MAP` + `Vector::SetValue`
  (`scan_function.cpp`), not the flat-vector writers the rest of the wide
  layout uses. That is a deliberate trade for a column that is sparse and
  deeply nested and not where a scan spends its time — but it means the path
  is wrong for a column expected to be densely populated: boxing every cell
  into a `Value` first costs real time on a hot column, so a future format
  whose appearance is not sparse should not reach for this path unchanged.
- **A `Solid` whose source writes `material.values` (or `texture.values`) flat
  instead of nested per shell — malformed CityJSON, since the spec requires one
  array per shell — flattens to an all-null theme rather than erroring.**
  `ForEachFace` (`appearance_flatten.cpp`) indexes a Solid's `values` by shell
  first (`values[shell_index]`); a flat array of ints then reads as non-array
  shell entries at every index, so every face comes back with no value.
  `face_semantics` shares this same `ForEachFace` and has the identical failure
  mode against the identical malformed input.

## COPY: what the rows cannot carry

Two kinds of content are **file-level**, not row-level: the source's `metadata` header
(the CRS above all) and its `appearance` object — only the per-geometry *references* are
columns, never the definitions.

- **`COPY` recovers its source from the parsed SELECT.** `FindCopySourceRef`
  (`copy_source_ref.cpp`) walks `CopyInfo::select_statement` for exactly one
  `read_cityjson[seq]` / `read_flatcitybuf` / `read_obj` call; it survives to our bind
  because `bind_copy.cpp:97` copies rather than moves it and `:118` hands the whole
  `CopyInfo` to `CopyFunctionBindInput`. **An ambiguous query — no reader call, more than
  one, or a non-literal path — returns `nullopt`, never a guess**: stamping a wrong CRS
  onto georeferenced output is worse than stamping none. `COPY my_table TO …` is not
  discoverable, which is what `metadata_from` is for; a `DUCKDB_LOG_WARNING` fires when
  neither applies. Precedence: `crs` / `metadata_query` > `metadata_from` > discovered
  source.
- **An OBJ source has no JSON block to lift `appearance` from.** `LoadSourceAppearance`
  builds it instead from the same `OBJReader` the bind already opened for metadata
  (`ReadMetadata`), re-emitted via `Appearance::ToJson`; a second `OBJReader` over the
  same path is never constructed, since the first one memoises its parse and
  `ReadAllChunks` on it is free. The reader never renumbers a face's texture-coordinate
  indices per object — they stay file-global into the file's one `vt` pool — so
  `LoadSourceAppearance` only stamps an empty `{"vertices-texture": []}` marker onto
  each feature whose geometry carries a `texture` (a feature with no texture is
  stamped with nothing); the marker's job is to tell `BuildAppearanceBlock`
  (`cityjson_writer.cpp`) that this feature has a definition to rebuild, not to carry
  any UVs itself. `BuildAppearanceBlock`/`BuildTexturePool` then build the feature's
  actual `vertices-texture` from the `[u, v]` pairs `apply_appearance` left inline on
  its own geometry, interning them in first-use order — so a textured feature's block
  on disk holds only the UVs it indexes, compacted, not the whole file's pool. The
  header line is the one exception: `WriteCityJSON`/`WriteCityJSONSeq` re-attach
  `source_appearance_header` verbatim, with no `BuildAppearanceBlock` call, so a
  whole-document CityJSON's top-level `vertices-texture` is whatever the OBJ's file-wide
  `vt` pool was.
- **Appearance blocks are per-feature and their refs are feature-local.** In CityJSONSeq
  every feature carries its own `appearance`, and its material/texture indices are local
  to that block, exactly as its boundary indices are local to its own `vertices` pool.
  `cityjson_materials`' `id` is a **global interning by concatenation order** across
  header + features — *not* the index any row's `material_lod*` uses. The writer re-emits
  each block onto the feature it came from and never merges them: merging preserves every
  count and identity a test would assert while silently re-pointing every reference.
  Blocks are carried as raw `json` so fields the `Material` / `Texture` structs do not
  model survive untouched.
- **`ValueToJson`'s default arm is a data-loss trap.** It renders anything without an
  explicit arm through `Value::ToString()` — DuckDB's *display* form, which is not valid
  ISO-8601 for temporal types. **The loss is invisible to any row-level comparison**,
  because the written value re-parses to the same `TIMESTAMP`; only a `read_text`
  assertion catches it. Any new type the reader infers needs a matching arm, not the
  default.
- **The COPY sink omits NULL attributes entirely** (`copy_function.cpp`, the
  `if (!val.IsNull())` guard), with two consequences. A key that is present-but-null in
  the source is written as absent — irreducible, since the reader surfaces both as SQL
  NULL, and pinned as an accepted loss in `cityjson_equivalence.test`. And an attribute
  null in *every* object is invisible to `fcb::add_attributes`, whose `guess_type` cannot
  type a JSON null — so the FCB writer declares attributes from the **source relation's
  column list**, and `FlatCityBufReader` additionally honours the header's own column
  declarations, appending so the feature sample stays authoritative on type and valued
  columns are not downgraded to the header's `String`. Both halves are needed; one alone
  leaves a 74-column source reading back as 68.
- **`flatcitybuf_metadata` reports `features_count`, not `city_objects_count`.** The
  header counts features; a row is a CityObject, and one feature may carry several.
  `city_objects_count` is SQL NULL for FCB — the true count needs a full decode a metadata
  call should not pay for, and a NULL is honest where a plausible wrong number is not. All
  three metadata functions share the schema, which is why the column is NULLed rather than
  dropped.
- **Local and sidecar appearance cells are indistinguishable.** UVs are
  inlined in both modes, so a material or texture cell has exactly the same
  shape whichever mode produced it — only the *numbering* of `id` differs
  (feature-local vs dataset-global sidecar). Mesh COPY is therefore *told* the
  form: `materials_query`/`textures_query` present means sidecar. A source read
  with `appearance := 'sidecar'` is refused without them; `FindCopySourceRef`
  carries that flag. The refusal only fires for a **discovered** source — a
  materialised table (`COPY my_table TO … (FORMAT obj)`) hides the
  `read_cityjson[seq](…, appearance := 'sidecar')` call that produced it, so the
  form cannot be told and the cells silently resolve as local-form instead of
  being refused.
- **Sidecar files and the temp-rename.** `Finalize` writes the main file to
  DuckDB's temp path, which is renamed afterwards. The `.mtl` and copied images
  (`obj`), and the `.bin` buffer and images (`gltf`), are not covered: they are
  written directly under the *final* stem, and `mtllib` / `buffers[0].uri` /
  each image's `uri` reference the final basename. Naming them from the temp
  path produces a file that references a name that never exists. A rename
  failure after a successful finalize therefore leaves the sidecars sitting
  beside a final path that was never created. For `obj`, images are copied
  lazily, inside the face loop, so a failure part-way through the write can
  leave copied images in the output directory with no `.obj` and no `.mtl`
  beside them: `WriteOBJ` closes the `.obj` after that loop and writes the
  `.mtl` after that again. `gltf`'s window is smaller but not absent:
  `WriteGltfSceneToFile` builds the whole `tinygltf::Model` in memory first,
  then writes the `.bin`, then every image, and only then opens the main file
  — so a main file that cannot be opened, or an image that fails after an
  earlier one succeeded, leaves those sidecars orphaned in the output
  directory.
- **tinygltf without stb.** Every translation unit that includes
  `tiny_gltf.h` must see `TINYGLTF_NO_STB_IMAGE` and
  `TINYGLTF_NO_STB_IMAGE_WRITE` (compile definitions on both targets); one TU
  without them makes the `TinyGLTF` constructor reference the stb-backed
  default callbacks and the link fails. With them, the default image writer
  is absent, so the `.gltf` path installs its own (`WriteRawImage`).
  `WriteRawImage`'s signature is tinygltf 2.9.x's eight-argument
  `WriteImageDataFunction`; it is not a virtual override and nothing checks it
  beyond the `SetImageWriter` call compiling, so re-check it against the
  typedef on any tinygltf version bump.
- **A `.gltf`'s sidecars.** tinygltf writes `buffers[0].uri` and image files
  relative to the *output path's directory*; that is DuckDB's temp path, which
  shares the final file's directory, so the names come from the final stem and
  the temp name never leaks.

## Readers

- **The CityJSONSeq reader is a forward stream.** `ReadAllChunks` and `ReadNFeatures`
  rewind so they can be asked more than once; `ReadNextFeature` deliberately does not,
  because it is the streaming scan's cursor.
- **Per-feature vertices are local.** In CityJSONSeq each line carries its own `vertices`,
  and geometry boundary indices reference those, not the header's.
- **An attribute column's name is not always its source name.** An attribute whose
  name, leading `_`s removed, collides case-insensitively with a reserved column is
  the column `_` + its name (`ID` → `_ID`, `_ID` → `__ID`). Everything that names a
  column goes through `EscapeAttributeName`; everything that reaches the source's
  own attributes — `GetAttributeValue`'s lookup, the source names `other` is tested
  against, FlatCityBuf's field mask, attribute-index pushdown and post-filter, and
  `COPY`'s attribute keys and FCB header declarations — goes back through
  `SourceAttributeName`. A site that skips it reads NULL for an escaped column, or
  puts the attribute into `other` as well as its column. `IsReservedColumnName` is
  the predicate for both, so it stays anchored to the LoD suffix grammar
  (`IsPerLodColumnName`: a minor always, canonical decimal, no bare forms): a prefix
  match would rename an innocent `geometry_lodging`, which cityparquet-rs keeps. COPY's
  `DetectColumnRole` uses the same grammar, or an attribute that kept its name is
  written back as geometry.
- **`lod=` keeps the suffixed column grammar** (`geometry_lod2_2`, not a bare `geometry`),
  which is what keeps the LoD recoverable on export.
- **The OBJ and MTL parser is this extension's own** (`obj_parser.cpp`, a pure
  kernel with no DuckDB types, so `test/cpp/run_obj_parser_tests.sh` can compile
  it alone). Its rules, where OBJ leaves room: every real goes through `strtod`,
  so a decimal literal becomes the correctly-rounded double rather than a
  digit-by-digit accumulation one ULP off; a line whose last non-blank character
  is `\` continues on the next, joined with a single space before anything
  tokenises it — **except a comment**, which never continues, because the `#` on
  the joined line would then swallow whatever followed and an exporter writing a
  Windows path into its header would silently lose a line; a `mtllib` naming
  several files loads every one of them, in order, and a name it has already
  attempted is skipped; `o`, `usemtl` and `newmtl` name whatever the rest of the
  line holds, trimmed, while `g` takes the *last* whitespace token (`g a b` is
  group `b`); `map_Kd` drops the texture options before the file name and keeps
  the rest of the line, so a name holding spaces survives. The MTL is read line
  by line with no continuation: a `map_Kd` naming a Windows path ends in a
  backslash often enough that joining there would cost more than it buys.
- **A face's indices are raw as written** — 1-based, negative = relative to the
  end of the list so far, 0 or unparseable = absent — and resolving them is the
  parser's job. The count is checked first: a two-corner `f` is reported as a
  face with fewer than three vertices, not as a bad index.
- **OBJ state persists across `o`.** A `usemtl` or `g` before an `o` still
  governs the faces after it. `cube.obj`'s slab pins this.
- **A repeated `o` resumes its object**, so the reader keeps a name → index map
  beside the object list. Resolving each `o` by scanning the objects seen so far
  makes the parse quadratic in the object count, which a national tile
  (hundreds of thousands of `o` lines) feels as tens of seconds.
- **A material record must be able to say a directive was absent.** Every field
  of `MtlMaterial` that a `.mtl` may omit is an `optional`, because a
  default-initialised one cannot tell an unstated `Ks` from a black one, and the
  sidecar row's answer to "what does this material say about its specular
  colour?" is SQL NULL rather than a value the file never gave. Everything the
  mapping does not cover — `illum`, `Ni`, `map_Ks`, `map_bump`, whatever else —
  goes into `other` verbatim, key and rest of line. A block is created only by a
  `newmtl` with a name, so a `.mtl` that is empty or nothing but comments
  declares no material at all rather than one with an empty name; that is the
  case `mtllib '…' declares no material` warns about. A `usemtl` that matches
  nothing declared warns too, once per distinct name — the parse carries on with
  the face unmaterialled, since a missing `.mtl` must not cost the geometry.

## CityGML

- **Nothing may throw across the C interface.** The file callbacks the Rust library
  reads through (`CityGMLFileAccess`) and the sink it writes through catch everything,
  keep the message, and return a status; the caller of the library function then
  raises it. An exception that unwound through Rust frames would be undefined
  behaviour, and under wasm an abort.
- **A string the library returns is the library's to free.** Every `char *` out of
  `citygml_ffi_*` goes through `TakeCityGMLString`, which copies it and calls
  `citygml_ffi_string_free`. A feature's bytes from `citygml_ffi_reader_next` are
  borrowed instead, and die at the next call on that reader.
- **`citygml_ffi.h` is written by hand.** It is not generated from the Rust source:
  a function whose signature changes on one side only links, and then reads garbage.
  Change both in one commit; `rust/citygml-ffi/src/tests.rs` calls every function with
  the C types.
- **A CityGML source has no JSON on disk.** Code that re-reads a source file's text
  for what the rows do not carry (COPY's appearance definitions) must ask the reader
  for `ReadCityJSONSeqText()` when the reader is a `CityGMLReader`, not read the path.
- **Template ids are positions.** The CityGML reader numbers a document's templates
  in the order its objects use them, so an `implicit_geometry.id` does not survive a
  round trip as a number. Compare objects with the template resolved.
- **`version` means CityGML's for `FORMAT citygml`.** The CityJSON version of the
  lines handed to the library is not an option there.
- **The default quantisation is taken from the coordinates.** The other formats
  default to a 1 mm transform; for CityGML that would round degrees to a hundred
  metres, so `WriteCityGML` picks the step per axis unless a transform was given.
- **An ADE schema is found relative to the document.** A document written somewhere
  else does not find a schema its `xsi:schemaLocation` names by a relative path, and
  its ADE values then read as text; `ade_schemas` states the location to write.

## FlatCityBuf

`flatcitybuf` is a released vcpkg port resolved from a git registry scoped to that single
package (`https://github.com/HideBa/vcpkg`, pinned `baseline`); everything else stays on
the builtin baseline. The entry is removed once the upstream microsoft/vcpkg PR merges.

- **`cpp-v<version>` tags are the C++ releases.** The bare `v<version>` tags in
  `cityjson/flatcitybuf` are the Rust crate cut from the same train, so `v0.7.7` and
  `cpp-v0.7.7` are *not* the same code. The port is at 0.10.0 and pins that release's
  commit.
- **`just vendor-fcb`** builds flatbuffers v25.9.23 and flatcitybuf 0.10.0 into the
  gitignored `.vendor/prefix` with `-DCMAKE_POSITION_INDEPENDENT_CODE=ON` — the loadable
  extension is a shared object, so both static libs need PIC. Point CMake at it with
  `-Dflatcitybuf_DIR` / `-Dflatbuffers_DIR` or `CMAKE_PREFIX_PATH`. **Never a session
  scratchpad**: a garbage-collected prefix breaks every relink. The recipe re-checks out
  the pinned tag each run, so a bump upgrades an existing `.vendor/src` clone.
- **`FileInfo`'s schema-optional strings are `std::optional<std::string>`** (`identifier`,
  `title`, `reference_date`, every `poc_*` bar the address members), because the Rust
  oracle distinguishes absent from present-but-empty: `Some("")` emits the key with an
  empty value, only `None` omits it. Gate on `.has_value()`, never `.empty()`.
- **`FCB_WITH_CURL` stays off.** HTTP goes through DuckDB's FileSystem/httpfs via
  `DuckDBRangeReader` (`duckdb_fs_range_reader.cpp`), so there is one HTTP stack and one
  credentials/secrets/proxy story.

### Selective deserialisation (`FcbFieldMask`)

`read_flatcitybuf` decodes only what the query projects. Invariant either way: one output
row per CityObject, and every projected column's value byte-identical across both paths.

- **Honour the per-object column schema.** `to_cityjson_feature` decodes attributes
  against each CityObject's *own* schema when it declares one, falling back to the
  header's; the filtered walk selects the schema the same way. Records are not
  self-delimiting, so an unknown column index or width aborts the walk rather than
  guessing and desynchronising the blob.
- **The full path ignores `mask.attributes` by design.** The attribute blob is small next
  to geometry, and hand-rolling geometry conversion would duplicate upstream logic, so
  `ComputeFcbFieldMask` clears `attributes` to `nullopt` for a full-path mask rather than
  leaving a misleading subset.
- **`other` forces a full attribute decode.** `GetAttributeValue` builds it from every
  non-predefined, non-geometry attribute.
- **`bbox` counts as geometry-derived**, alongside `geometry_lod*` /
  `geometry_vertices_lod*` / `geometry_properties_lod*` / `material_lod*` /
  `texture_lod*` — it is computed from vertices, not read from a stored field.
  `IsGeometryDerivedColumn` classifies by `ColumnType` first, falling back to the name
  grammar, and errs towards decoding *more*: over-decoding is a lost saving,
  under-decoding is a wrong answer.
- **`read_flatcitybuf` materialises in `init_global`, not at bind.** Projection is known
  only at `TableFunctionInitInput::column_ids`, so `FlatCityBufBind` calls
  `BindCityJSONReadRaw(..., materialise = false)` and `FlatCityBufInitGlobal` runs the one
  real read, setting `use_global_chunks`. **Anything reading `bind_data.chunks` /
  `bind_data.scan_plan` sees nothing for FCB** — `MaterializedScan` picks the global-state
  override, and `FlatCityBufCardinality` answers from the header's `features_count` (an
  estimate: it counts features, rows are CityObjects).
- **`Byte` is UNSIGNED `u8`**, `UByte` is `u8`, `Binary` is a u32 LE length plus raw
  bytes. Decoding `Byte` as `i8` turns a stored 200 into -56. `BuildKeyValue` uses
  `KeyValue::from_u8` for `Byte`, because `compare_keys` *throws* when the supplied key's
  kind differs from the one `select_attr` derives from the column.
- **`Byte` / `UByte` / `Binary` parity is unverified by fixture.** `guess_type`
  (`writer/attribute.cpp`) emits only `Bool`/`Long`/`ULong`/`Double`/`String`/`DateTime`/
  `Json`, so nothing this stack writes can carry one, and `test_fcb_selective.cpp`'s T3
  light-vs-full comparison never sees one. They are covered only by T5's synthetic blobs,
  which exercise the light path alone. A real fixture would have to come from upstream.

## DuckDB-Wasm

CI builds `wasm_mvp`, `wasm_eh` and `wasm_threads`
(`extension-ci-tools/config/distribution_matrix.json`) under emsdk 6.0.9 and the
`wasm32-emscripten` triplet, with a plain `make <arch>`.

Locally: `just wasm-setup` once — installs the pinned emsdk and a vcpkg checkout into the
gitignored `.vendor/` (~2 GB, ~10 min), including an explicit `git fetch` of `vcpkg.json`'s
`builtin-baseline` commit, which a shallow clone does not contain and without which
manifest resolution fails. Then `just wasm <flavour>` sources `.vendor/emsdk/emsdk_env.sh`
and runs `make <flavour>` with `VCPKG_TOOLCHAIN_PATH` pointing into `.vendor/vcpkg`. The
artefact lands at `build/<flavour>/extension/cityjson/cityjson.duckdb_extension.wasm`; the
native `build/release` tree is untouched. ~4 min clean. Pins live in justfile variables
(`emsdk_version`, `vcpkg_baseline`).

`flavour` defaults to `wasm_mvp`, which is what `just test-wasm` asserts against. **A
browser needs `just wasm wasm_eh`**: `selectBundle()` picks the `eh` bundle wherever
native wasm exceptions are available, an `eh` instance can only load `eh` extensions,
and — per the error-reporting trap below — `eh` is the only flavour that surfaces a
DuckDB error message rather than a `ReferenceError`. The `eh` artefact loads into a
browser DuckDB-Wasm instance from a local extension repository:

```sql
SET custom_extension_repository='http://localhost:8080/ext';  -- <repo>/v2.0.0/wasm_eh/
INSTALL cityjson; LOAD cityjson;
```

with `allowUnsignedExtensions: true` in `db.open()`, since the artefact is not signed by
DuckDB Labs. The build also writes that layout itself, at
`build/<flavour>/repository/<version>/<flavour>/`.

- **No `GEN=ninja` here, unlike every other build recipe.** The wasm targets in
  `extension-ci-tools/makefiles/duckdb_extension.Makefile` hardcode
  `emmake make -j8 -Cbuild/wasm_mvp`, so a Ninja-generated tree dies with "No targets
  specified and no makefile found". Recovering also needs `rm -rf build/wasm_mvp`, since
  CMake refuses to switch generator in an existing cache.
- **The side-module linking trap.** Under Emscripten `build_loadable_extension()` makes
  the target a **static library**, for which `LINK_LIBRARIES` is inert; the real artefact
  comes from a post-build `emcc … -sSIDE_MODULE=2 … ${TO_BE_LINKED}`. `-sSIDE_MODULE`
  leaves unresolved symbols as *imports* rather than erroring, so the build reports
  success and the `.wasm` is rejected only at `LOAD` time (`bad export type for
  '…fcb::RangeReader::read_batch…': undefined`). The knob is
  `DUCKDB_EXTENSION_CITYJSON_LINKED_LIBS`, set in `CMakeLists.txt` immediately before the
  `build_loadable_extension()` call, space-separated because the function runs
  `separate_arguments()`. Generator expressions resolve at generate time, so naming
  targets `find_package(flatcitybuf)` creates further down works. **Any new native
  dependency goes there too, with its own transitive dependencies** — `flatbuffers` is
  listed explicitly because nothing transitive survives a plain `emcc` invocation.

`just test-wasm` runs `test/wasm/run_wasm_smoke.sh`, a Node harness against
`@duckdb/duckdb-wasm` (pinned `1.33.1-dev64.0`, which carries DuckDB `v1.5.5`). No
`@duckdb/duckdb-wasm` release carries DuckDB `v2.0.0`, the submodule's version, so this
build's artefact is rejected on its version footer until one does; re-pin then. It needs `just wasm` to have produced the artefact (override with
`CITYJSON_WASM_EXT`) and asserts the native build's oracle values. Every part of the
loading incantation is load-bearing:

- **Offer the `mvp` bundle only.** Given a choice, `selectBundle()` picks `eh` under Node,
  `pragma_platform()` then reports `wasm_eh`, and a `wasm_mvp` extension cannot load into
  it.
- **`allowUnsignedExtensions: true`** in `db.open()` — the artefact is not signed by
  DuckDB Labs.
- **`LOAD '<path>'` does not go through DuckDB's filesystem**, so `registerFileBuffer()`
  is useless for it. Under Node the loader treats the argument as a URL and looks for a
  cached copy under `os.homedir()/.duckdb/extensions/<last four path segments>`; on a
  **miss** it spawns a worker and blocks on an `Atomics.wait` a rejected fetch never
  notifies, hanging forever instead of erroring. The harness points `HOME` at
  `test/wasm/.cache-home` and seeds that slot, so no fetch is attempted.
- **The `wasm_mvp` bundle cannot report errors unshimmed.** It references `_setThrew` /
  `___cxa_can_catch` without defining them, so the first C++ exception surfaces as
  `ReferenceError: _setThrew is not defined` rather than the real message — reproducible
  on a stock instance with no extension loaded, and absent from the `eh` bundle. The
  harness wraps `WebAssembly.instantiate` / `WebAssembly.Instance`, binds the missing
  globals from the module's own exports, and keeps a standing assertion that a bad table
  name yields a `Catalog Error` and not a `ReferenceError`. Without it, every failure the
  harness prints is a lie.
- **Remote reads are XFAIL under Node, and `httpfs` is not the reason.** DuckDB-Wasm's
  *Node* runtime implements one data protocol: `openFile()` handles `NODE_FS` and answers
  `HTTP` / `S3` / the browser protocols with "Unsupported data protocol", reaching SQL as
  an opaque `error: 4061000`. The **browser** runtime does do HTTP via synchronous
  `XMLHttpRequest` range requests, so the same artefact may read remotely there; Node
  cannot be where we prove it. The harness classifies rather than skips: only that precise
  signature is XFAIL, anything else is a hard failure, so the day Node learns HTTP the
  assertion turns green on its own. `src/` carries no wasm-specific guard.
- **Mesh output**: OBJ writes its `.obj`, `.mtl` and copied images through DuckDB's
  FileSystem, so the host can read every file back (a set: zip them to hand to a user).
  `gltf`/`glb` write through tinygltf's local file streams, which land in Emscripten's
  MEMFS where the host never sees them; `just test-wasm` covers OBJ only.
- **Under Node, a read creates the file it misses.** DuckDB-Wasm's Node runtime opens
  every `NODE_FS` path with `O_CREAT`, so reading a file that does not exist leaves an
  empty one behind. An OBJ whose `.mtl` names a missing texture gets that texture
  created, 0 bytes, beside it the first time the writer looks for the image, and the
  image then counts as found. The harness therefore reads OBJ fixtures from copies in
  its temp directory, never from `test/data/obj`, and asserts that directory is
  unchanged afterwards.

The `_setThrew` shim and the `Atomics.wait` hang are upstream duckdb-wasm defects,
neither reported.

## Test fixtures

- **`test/sql/cityjson_corpus_parity.test` uses upstream-produced fixtures.** The hosted
  corpus (`https://cityjson.open3d.city/corpus/`) holds the same three 3DBAG features as
  `small.city.jsonl`, `small.city.json`, `small.fcb` and the CityParquet package
  `small/building.parquet` + `metadata.json`, none written by this extension — so a
  disagreement between two of our readers is evidence about us rather than a circular
  oracle. All three CityJSON-family readers agree at 70 columns with a zero name+type
  diff. The hosted CityParquet file predates the spec's `implicit_geometry` name and
  carries `template` instead, plus `other_attributes` -- an ordinary attribute column
  that fixture's writer happens to carry, not this format's reserved `other` escape
  hatch; every other column the readers emit is in it.
- **Do not assert WKB byte-equality between the two JSON readers on that corpus**, however
  much sharing `wkb_encoder.cpp` invites it. Its two files are quantised against different
  transform origins (`translate` `[85088.390625, 446394.25, 45.648…]` vs
  `[84593.249625, 446459.603, -0.304…]`), so the same real-world coordinate is stored as
  different integers and dequantises one ULP apart — the blobs differ while the geometry
  does not. Structure is asserted through WKB byte *length*; coordinates get a 1e-9
  tolerance.
- **`test/sql/cityjson_fcb_remote.test`'s bbox is hard-wired** to a 500 m square inside
  the default hosted 3DBAG subset (RD New / EPSG:7415). sqllogictest `test-env` defaults
  are overridable only through `--test-config`, so a different `FCB_REMOTE_TEST_URL` needs
  a matching bbox — and the reader materialises every matching feature in one go.
