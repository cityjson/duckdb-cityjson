//! Paths as text. A document's path may be a URL or a name in a browser's
//! virtual file system, so nothing here asks a file system.

/// The path `location` names relative to the file at `base`: beside it,
/// with `.` and `..` segments resolved. A `location` that is itself absolute
/// (a leading `/`, a drive, a scheme) is returned as it is.
pub fn join(base: &str, location: &str) -> String {
    let location = location.replace('\\', "/");
    if location.starts_with('/') || location.contains("://") || has_drive(&location) {
        return location;
    }
    let base = base.replace('\\', "/");
    // What `..` must not climb past: a URL's scheme and host, a drive, the
    // root.
    let root = root_len(&base);
    let (root, rest) = base.split_at(root);
    let mut segments: Vec<&str> = rest.split('/').collect();
    // The document's own name.
    segments.pop();
    for segment in location.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                if matches!(segments.last(), Some(&last) if last != "..") {
                    segments.pop();
                } else if root.is_empty() {
                    segments.push("..");
                }
            }
            name => segments.push(name),
        }
    }
    format!("{root}{}", segments.join("/"))
}

fn has_drive(path: &str) -> bool {
    let bytes = path.as_bytes();
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

/// The length of the part of `path` that names no directory to leave:
/// `https://host/`, `s3://bucket/`, `C:/`, `/`.
fn root_len(path: &str) -> usize {
    if let Some(scheme) = path.find("://") {
        let after = scheme + 3;
        return match path[after..].find('/') {
            Some(slash) => after + slash + 1,
            None => path.len(),
        };
    }
    if has_drive(path) {
        return if path.as_bytes().get(2) == Some(&b'/') {
            3
        } else {
            2
        };
    }
    usize::from(path.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::join;

    #[test]
    fn a_relative_location_is_beside_the_document() {
        assert_eq!(join("a/b/doc.gml", "schema.xsd"), "a/b/schema.xsd");
        assert_eq!(join("doc.gml", "schema.xsd"), "schema.xsd");
        assert_eq!(join("/a/doc.gml", "./s/x.xsd"), "/a/s/x.xsd");
    }

    #[test]
    fn dot_dot_climbs_but_not_past_the_root() {
        assert_eq!(join("/a/b/c/doc.gml", "../../s/x.xsd"), "/a/s/x.xsd");
        assert_eq!(join("/doc.gml", "../x.xsd"), "/x.xsd");
        assert_eq!(join("a/doc.gml", "../../x.xsd"), "../x.xsd");
        assert_eq!(
            join("https://host/data/udx/bldg/doc.gml", "../../schemas/x.xsd"),
            "https://host/data/schemas/x.xsd"
        );
        assert_eq!(
            join("https://host/doc.gml", "../x.xsd"),
            "https://host/x.xsd"
        );
        assert_eq!(
            join("s3://bucket/a/doc.gml", "x.xsd"),
            "s3://bucket/a/x.xsd"
        );
    }

    #[test]
    fn windows_paths_are_read_with_either_separator() {
        assert_eq!(join(r"C:\data\doc.gml", r"..\s\x.xsd"), "C:/s/x.xsd");
    }

    #[test]
    fn an_absolute_location_is_itself() {
        assert_eq!(join("a/doc.gml", "/s/x.xsd"), "/s/x.xsd");
        assert_eq!(join("a/doc.gml", "https://h/x.xsd"), "https://h/x.xsd");
        assert_eq!(join("a/doc.gml", "C:/s/x.xsd"), "C:/s/x.xsd");
    }
}
