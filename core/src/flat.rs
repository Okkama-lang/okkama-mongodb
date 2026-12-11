//! BSON across the extension boundary as seven parallel columns.
//!
//! ABI 1 carries scalars, strings, byte strings and arrays of one element
//! shape, not trees. A BSON document therefore travels as a list of nodes,
//! one entry per node in each column:
//!
//! | column  | meaning                                                         |
//! |---------|-----------------------------------------------------------------|
//! | `kinds` | the BSON element type number (see [`Kind`])                     |
//! | `a`     | an integer payload, or the container's child position or count  |
//! | `b`     | a second integer payload, or the container's child count        |
//! | `names` | the field name (`""` for array items and the root)               |
//! | `texts` | a text payload                                                  |
//! | `floats`| a double payload                                                |
//! | `blobs` | a byte payload (binary data, ObjectId bytes)                    |
//!
//! Requests (Okkama to Rust) list nodes in **preorder**: a document or an
//! array has its child count in `a`, and its children follow it. Replies
//! (Rust to Okkama) list nodes **breadth first**: a container has the
//! position of its first child in `a` and the child count in `b`, so the
//! children of every container are contiguous and the Okkama side can build
//! the tree with `map` over a range, without mutable state.
//!
//! Payloads per kind (both directions unless said otherwise):
//!
//! - double: `floats`; `a` is 0 for a finite value, 1 NaN, 2 +infinity,
//!   3 -infinity (an Okkama float is always finite);
//! - string, JavaScript, symbol, decimal128 (canonical text): `texts`;
//! - binary: subtype in `a`, bytes in `blobs`;
//! - ObjectId: 12 bytes in `blobs`;
//! - boolean: `a` is 0 or 1; datetime: milliseconds since the Unix epoch in
//!   `a`; int32 and int64: `a`;
//! - regular expression: `texts` is the pattern, a NUL, then the options
//!   (neither may contain NUL in BSON);
//! - DBPointer: namespace in `texts`, ObjectId bytes in `blobs`;
//! - JavaScript with scope: code in `texts`, the scope document is its only
//!   child;
//! - timestamp: `a` is the time (seconds), `b` the increment;
//! - null, undefined, MinKey, MaxKey: nothing.

use crate::failure::Failure;
use mongodb::bson::{
    Binary, Bson, Decimal128, Document, JavaScriptCodeWithScope, RawBsonRef, RawDocumentBuf, Regex, Timestamp,
    oid::ObjectId, spec::BinarySubtype,
};
use std::collections::VecDeque;

/// The BSON element type numbers used in `kinds`. MinKey is -1 (0xFF in BSON).
pub struct Kind;

impl Kind {
    pub const DOUBLE: i64 = 1;
    pub const STRING: i64 = 2;
    pub const DOCUMENT: i64 = 3;
    pub const ARRAY: i64 = 4;
    pub const BINARY: i64 = 5;
    pub const UNDEFINED: i64 = 6;
    pub const OBJECT_ID: i64 = 7;
    pub const BOOLEAN: i64 = 8;
    pub const DATETIME: i64 = 9;
    pub const NULL: i64 = 10;
    pub const REGEX: i64 = 11;
    pub const DB_POINTER: i64 = 12;
    pub const JAVASCRIPT: i64 = 13;
    pub const SYMBOL: i64 = 14;
    pub const JAVASCRIPT_WITH_SCOPE: i64 = 15;
    pub const INT32: i64 = 16;
    pub const TIMESTAMP: i64 = 17;
    pub const INT64: i64 = 18;
    pub const DECIMAL128: i64 = 19;
    pub const MAX_KEY: i64 = 127;
    pub const MIN_KEY: i64 = -1;
}

/// Nesting limit for requests, as the server's (100 levels of documents and
/// arrays); deeper input is refused before anything is sent.
pub const MAX_DEPTH: usize = 100;

/// The seven columns.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Flat {
    pub kinds: Vec<i64>,
    pub a: Vec<i64>,
    pub b: Vec<i64>,
    pub names: Vec<String>,
    pub texts: Vec<String>,
    pub floats: Vec<f64>,
    pub blobs: Vec<Vec<u8>>,
}

impl Flat {
    pub fn len(&self) -> usize {
        self.kinds.len()
    }

    pub fn is_empty(&self) -> bool {
        self.kinds.is_empty()
    }

    fn push(&mut self, kind: i64, a: i64, b: i64, name: &str) -> usize {
        self.kinds.push(kind);
        self.a.push(a);
        self.b.push(b);
        self.names.push(name.to_owned());
        self.texts.push(String::new());
        self.floats.push(0.0);
        self.blobs.push(Vec::new());
        self.kinds.len() - 1
    }

    fn check_columns(&self) -> Result<(), Failure> {
        let n = self.kinds.len();
        let same =
            [self.a.len(), self.b.len(), self.names.len(), self.texts.len(), self.floats.len(), self.blobs.len()]
                .iter()
                .all(|len| *len == n);
        if !same {
            return Err(Failure::argument("BSON columns of different lengths"));
        }
        if n == 0 {
            return Err(Failure::argument("an empty BSON request"));
        }
        Ok(())
    }

    // ---- requests: preorder, Okkama to Rust ----

    /// The document a preorder request holds: its first node must be a
    /// document, and every node must belong to it.
    pub fn to_document(&self) -> Result<Document, Failure> {
        self.check_columns()?;
        if self.kinds[0] != Kind::DOCUMENT {
            return Err(Failure::argument("a BSON request must be a document"));
        }
        let mut reader = Reader { flat: self, next: 0 };
        let root = reader.value(0, "")?;
        if reader.next != self.len() {
            return Err(Failure::argument("BSON nodes after the end of the document"));
        }
        match root {
            Bson::Document(document) => Ok(document),
            _ => unreachable!("checked above"),
        }
    }

    /// The preorder encoding of a document (the request form). The Okkama
    /// side writes requests; this exists for tests and symmetry.
    pub fn preorder(document: &Document) -> Flat {
        let mut flat = Flat::default();
        let root = flat.push(Kind::DOCUMENT, document.len() as i64, 0, "");
        let _ = root;
        for (name, value) in document {
            preorder_value(&mut flat, name, value);
        }
        flat
    }

    // ---- replies: breadth first, Rust to Okkama ----

    /// The breadth-first encoding of a document (the reply form).
    pub fn from_document(document: &Document) -> Flat {
        let mut flat = Flat::default();
        let mut queue: VecDeque<(usize, Children)> = VecDeque::new();
        let root = flat.push(Kind::DOCUMENT, 0, document.len() as i64, "");
        queue.push_back((root, Children::Document(document)));
        while let Some((parent, children)) = queue.pop_front() {
            let first = flat.len() as i64;
            match children {
                Children::Document(document) => {
                    flat.a[parent] = first;
                    flat.b[parent] = document.len() as i64;
                    for (name, value) in document {
                        if let Some(more) = bfs_value(&mut flat, name, value) {
                            queue.push_back(more);
                        }
                    }
                }
                Children::Array(items) => {
                    flat.a[parent] = first;
                    flat.b[parent] = items.len() as i64;
                    for value in items {
                        if let Some(more) = bfs_value(&mut flat, "", value) {
                            queue.push_back(more);
                        }
                    }
                }
                Children::Scope(scope) => {
                    flat.a[parent] = first;
                    flat.b[parent] = 1;
                    let node = flat.push(Kind::DOCUMENT, 0, 0, "");
                    queue.push_back((node, Children::Document(scope)));
                }
            }
        }
        flat
    }

    /// The document a breadth-first reply holds (for tests).
    pub fn from_bfs(&self) -> Result<Document, Failure> {
        self.check_columns()?;
        match bfs_node(self, 0, 0)? {
            Bson::Document(document) => Ok(document),
            _ => Err(Failure::argument("a BSON reply must be a document")),
        }
    }
}

enum Children<'a> {
    Document(&'a Document),
    Array(&'a Vec<Bson>),
    /// The scope of JavaScript with scope: one child, the scope document.
    Scope(&'a Document),
}

fn special(value: f64) -> i64 {
    if value.is_nan() {
        1
    } else if value == f64::INFINITY {
        2
    } else if value == f64::NEG_INFINITY {
        3
    } else {
        0
    }
}

fn regex_text(regex: &Regex) -> String {
    format!("{}\0{}", regex.pattern.as_str(), regex.options.as_str())
}

/// Writes one non-container payload into node `at`; containers are handled
/// by the callers.
fn scalar(flat: &mut Flat, at: usize, value: &Bson) {
    match value {
        Bson::Double(v) => {
            let code = special(*v);
            flat.a[at] = code;
            flat.floats[at] = if code == 0 { *v } else { 0.0 };
        }
        Bson::String(s) | Bson::JavaScriptCode(s) | Bson::Symbol(s) => flat.texts[at] = s.clone(),
        Bson::Binary(binary) => {
            flat.a[at] = i64::from(u8::from(binary.subtype));
            flat.blobs[at] = binary.bytes.clone();
        }
        Bson::ObjectId(id) => flat.blobs[at] = id.bytes().to_vec(),
        Bson::Boolean(v) => flat.a[at] = i64::from(*v),
        Bson::DateTime(v) => flat.a[at] = v.timestamp_millis(),
        Bson::RegularExpression(regex) => flat.texts[at] = regex_text(regex),
        Bson::DbPointer(_) => {
            let (namespace, id) = db_pointer_parts(value);
            flat.texts[at] = namespace;
            flat.blobs[at] = id.to_vec();
        }
        Bson::JavaScriptCodeWithScope(code) => flat.texts[at] = code.code.clone(),
        Bson::Int32(v) => flat.a[at] = i64::from(*v),
        Bson::Int64(v) => flat.a[at] = *v,
        Bson::Timestamp(ts) => {
            flat.a[at] = i64::from(ts.time);
            flat.b[at] = i64::from(ts.increment);
        }
        Bson::Decimal128(d) => flat.texts[at] = d.to_string(),
        Bson::Null | Bson::Undefined | Bson::MinKey | Bson::MaxKey | Bson::Document(_) | Bson::Array(_) => {}
    }
}

fn kind_of(value: &Bson) -> i64 {
    match value {
        Bson::Double(_) => Kind::DOUBLE,
        Bson::String(_) => Kind::STRING,
        Bson::Document(_) => Kind::DOCUMENT,
        Bson::Array(_) => Kind::ARRAY,
        Bson::Binary(_) => Kind::BINARY,
        Bson::Undefined => Kind::UNDEFINED,
        Bson::ObjectId(_) => Kind::OBJECT_ID,
        Bson::Boolean(_) => Kind::BOOLEAN,
        Bson::DateTime(_) => Kind::DATETIME,
        Bson::Null => Kind::NULL,
        Bson::RegularExpression(_) => Kind::REGEX,
        Bson::DbPointer(_) => Kind::DB_POINTER,
        Bson::JavaScriptCode(_) => Kind::JAVASCRIPT,
        Bson::Symbol(_) => Kind::SYMBOL,
        Bson::JavaScriptCodeWithScope(_) => Kind::JAVASCRIPT_WITH_SCOPE,
        Bson::Int32(_) => Kind::INT32,
        Bson::Timestamp(_) => Kind::TIMESTAMP,
        Bson::Int64(_) => Kind::INT64,
        Bson::Decimal128(_) => Kind::DECIMAL128,
        Bson::MaxKey => Kind::MAX_KEY,
        Bson::MinKey => Kind::MIN_KEY,
    }
}

fn preorder_value(flat: &mut Flat, name: &str, value: &Bson) {
    let at = flat.push(kind_of(value), 0, 0, name);
    match value {
        Bson::Document(document) => {
            flat.a[at] = document.len() as i64;
            for (child, item) in document {
                preorder_value(flat, child, item);
            }
        }
        Bson::Array(items) => {
            flat.a[at] = items.len() as i64;
            for item in items {
                preorder_value(flat, "", item);
            }
        }
        Bson::JavaScriptCodeWithScope(code) => {
            scalar(flat, at, value);
            let scope = Bson::Document(code.scope.clone());
            preorder_value(flat, "", &scope);
        }
        _ => scalar(flat, at, value),
    }
}

fn bfs_value<'a>(flat: &mut Flat, name: &str, value: &'a Bson) -> Option<(usize, Children<'a>)> {
    let at = flat.push(kind_of(value), 0, 0, name);
    match value {
        Bson::Document(document) => Some((at, Children::Document(document))),
        Bson::Array(items) => Some((at, Children::Array(items))),
        Bson::JavaScriptCodeWithScope(code) => {
            scalar(flat, at, value);
            Some((at, Children::Scope(&code.scope)))
        }
        _ => {
            scalar(flat, at, value);
            None
        }
    }
}

fn bfs_node(flat: &Flat, at: usize, depth: usize) -> Result<Bson, Failure> {
    if depth > MAX_DEPTH + 1 {
        return Err(Failure::argument("BSON nested too deeply"));
    }
    let kind = flat.kinds[at];
    let children = |flat: &Flat| -> Result<Vec<usize>, Failure> {
        let first = usize::try_from(flat.a[at]).map_err(|_| Failure::argument("bad child position"))?;
        let count = usize::try_from(flat.b[at]).map_err(|_| Failure::argument("bad child count"))?;
        if first <= at || first + count > flat.len() {
            return Err(Failure::argument("bad child range"));
        }
        Ok((first..first + count).collect())
    };
    Ok(match kind {
        Kind::DOCUMENT => {
            let mut document = Document::new();
            for child in children(flat)? {
                document.insert(flat.names[child].clone(), bfs_node(flat, child, depth + 1)?);
            }
            Bson::Document(document)
        }
        Kind::ARRAY => {
            let mut items = Vec::new();
            for child in children(flat)? {
                items.push(bfs_node(flat, child, depth + 1)?);
            }
            Bson::Array(items)
        }
        Kind::JAVASCRIPT_WITH_SCOPE => {
            let scope = children(flat)?;
            let [scope] = scope.as_slice() else {
                return Err(Failure::argument("JavaScript with scope needs one scope"));
            };
            match bfs_node(flat, *scope, depth + 1)? {
                Bson::Document(scope) => {
                    Bson::JavaScriptCodeWithScope(JavaScriptCodeWithScope { code: flat.texts[at].clone(), scope })
                }
                _ => return Err(Failure::argument("a JavaScript scope must be a document")),
            }
        }
        _ => leaf(flat, at, "")?,
    })
}

/// A non-container node of either encoding. `path` names it in errors.
fn leaf(flat: &Flat, at: usize, path: &str) -> Result<Bson, Failure> {
    let a = flat.a[at];
    let b = flat.b[at];
    let text = &flat.texts[at];
    let blob = &flat.blobs[at];
    let bad = |what: &str| Failure::argument(format!("{what} at {}", describe(path)));
    Ok(match flat.kinds[at] {
        Kind::DOUBLE => match a {
            0 => Bson::Double(flat.floats[at]),
            1 => Bson::Double(f64::NAN),
            2 => Bson::Double(f64::INFINITY),
            3 => Bson::Double(f64::NEG_INFINITY),
            _ => return Err(bad("an unknown special double")),
        },
        Kind::STRING => Bson::String(text.clone()),
        Kind::BINARY => {
            let subtype = u8::try_from(a).map_err(|_| bad("a binary subtype outside 0..255"))?;
            Bson::Binary(Binary { subtype: BinarySubtype::from(subtype), bytes: blob.clone() })
        }
        Kind::UNDEFINED => Bson::Undefined,
        Kind::OBJECT_ID => Bson::ObjectId(object_id(blob).ok_or_else(|| bad("an ObjectId that is not 12 bytes"))?),
        Kind::BOOLEAN => Bson::Boolean(a != 0),
        Kind::DATETIME => Bson::DateTime(mongodb::bson::DateTime::from_millis(a)),
        Kind::NULL => Bson::Null,
        Kind::REGEX => {
            let (pattern, options) =
                text.split_once('\0').ok_or_else(|| bad("a regular expression without options"))?;
            if options.contains('\0') {
                return Err(bad("NUL in regular expression options"));
            }
            let mut sorted: Vec<char> = options.chars().collect();
            sorted.sort_unstable();
            let options: String = sorted.into_iter().collect();
            Bson::RegularExpression(Regex {
                pattern: pattern.to_owned().try_into().map_err(|_| bad("NUL in a regular expression"))?,
                options: options.try_into().map_err(|_| bad("NUL in regular expression options"))?,
            })
        }
        Kind::DB_POINTER => {
            let id = object_id(blob).ok_or_else(|| bad("a DBPointer id that is not 12 bytes"))?;
            db_pointer(text, id).ok_or_else(|| bad("a DBPointer namespace with NUL"))?
        }
        Kind::JAVASCRIPT => Bson::JavaScriptCode(text.clone()),
        Kind::SYMBOL => Bson::Symbol(text.clone()),
        Kind::INT32 => Bson::Int32(i32::try_from(a).map_err(|_| bad("an int32 outside -2^31..2^31-1"))?),
        Kind::TIMESTAMP => Bson::Timestamp(Timestamp {
            time: u32::try_from(a).map_err(|_| bad("a timestamp time outside 0..2^32-1"))?,
            increment: u32::try_from(b).map_err(|_| bad("a timestamp increment outside 0..2^32-1"))?,
        }),
        Kind::INT64 => Bson::Int64(a),
        Kind::DECIMAL128 => {
            Bson::Decimal128(text.parse::<Decimal128>().map_err(|_| bad("a decimal128 that does not parse"))?)
        }
        Kind::MAX_KEY => Bson::MaxKey,
        Kind::MIN_KEY => Bson::MinKey,
        _ => return Err(bad("an unknown BSON kind")),
    })
}

fn describe(path: &str) -> String {
    if path.is_empty() { "the top level".to_owned() } else { format!("field {path:?}") }
}

fn object_id(blob: &[u8]) -> Option<ObjectId> {
    let bytes: [u8; 12] = blob.try_into().ok()?;
    Some(ObjectId::from_bytes(bytes))
}

/// The namespace and id of a DBPointer. The bson crate keeps both private, so
/// they are read back from the value's BSON bytes.
fn db_pointer_parts(value: &Bson) -> (String, [u8; 12]) {
    let mut document = Document::new();
    document.insert("p", value.clone());
    let bytes = RawDocumentBuf::try_from(&document).map(RawDocumentBuf::into_bytes).unwrap_or_default();
    // int32 size, type 0x0C, "p\0", int32 length, namespace, NUL, 12 id bytes, NUL
    let parsed = (|| {
        let length = i32::from_le_bytes(bytes.get(7..11)?.try_into().ok()?);
        let length = usize::try_from(length).ok()?;
        let namespace = std::str::from_utf8(bytes.get(11..11 + length - 1)?).ok()?.to_owned();
        let id: [u8; 12] = bytes.get(11 + length..11 + length + 12)?.try_into().ok()?;
        Some((namespace, id))
    })();
    parsed.unwrap_or_default()
}

/// A DBPointer from its parts, through its BSON bytes (see above).
fn db_pointer(namespace: &str, id: ObjectId) -> Option<Bson> {
    if namespace.contains('\0') {
        return None;
    }
    let mut element = vec![0x0C, b'p', 0];
    element.extend_from_slice(&((namespace.len() + 1) as i32).to_le_bytes());
    element.extend_from_slice(namespace.as_bytes());
    element.push(0);
    element.extend_from_slice(&id.bytes());
    let mut bytes = ((element.len() + 5) as i32).to_le_bytes().to_vec();
    bytes.extend(element);
    bytes.push(0);
    let raw = RawDocumentBuf::from_bytes(bytes).ok()?;
    match raw.get("p").ok()?? {
        RawBsonRef::DbPointer(_) => Bson::try_from(raw.get("p").ok()??).ok(),
        _ => None,
    }
}

/// Preorder request reader.
struct Reader<'a> {
    flat: &'a Flat,
    next: usize,
}

impl Reader<'_> {
    fn take(&mut self) -> Result<usize, Failure> {
        if self.next >= self.flat.len() {
            return Err(Failure::argument("BSON request ends inside a document"));
        }
        self.next += 1;
        Ok(self.next - 1)
    }

    fn value(&mut self, depth: usize, path: &str) -> Result<Bson, Failure> {
        let at = self.take()?;
        let flat = self.flat;
        let here = if path.is_empty() { flat.names[at].clone() } else { format!("{path}.{}", flat.names[at]) };
        let count = |what: &str| -> Result<usize, Failure> {
            usize::try_from(flat.a[at]).map_err(|_| Failure::argument(format!("a negative {what} size")))
        };
        match flat.kinds[at] {
            Kind::DOCUMENT | Kind::ARRAY if depth > MAX_DEPTH => {
                Err(Failure::argument(format!("BSON nested deeper than {MAX_DEPTH} levels")))
            }
            Kind::DOCUMENT => {
                let size = count("document")?;
                let mut document = Document::new();
                for _ in 0..size {
                    let name = self.flat.names.get(self.next).cloned().unwrap_or_default();
                    if name.contains('\0') {
                        return Err(Failure::argument(format!("a field name with NUL in {}", describe(&here))));
                    }
                    let value = self.value(depth + 1, &here)?;
                    if document.contains_key(&name) {
                        return Err(Failure::argument(format!("field {name:?} repeated in {}", describe(&here))));
                    }
                    document.insert(name, value);
                }
                Ok(Bson::Document(document))
            }
            Kind::ARRAY => {
                let size = count("array")?;
                let mut items = Vec::with_capacity(size.min(1 << 16));
                for index in 0..size {
                    items.push(self.value(depth + 1, &format!("{here}.{index}"))?);
                }
                Ok(Bson::Array(items))
            }
            Kind::JAVASCRIPT_WITH_SCOPE => {
                let code = flat.texts[at].clone();
                match self.value(depth + 1, &here)? {
                    Bson::Document(scope) => Ok(Bson::JavaScriptCodeWithScope(JavaScriptCodeWithScope { code, scope })),
                    _ => Err(Failure::argument("a JavaScript scope must be a document")),
                }
            }
            _ => leaf(flat, at, &here),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::doc;

    fn every_kind() -> Document {
        doc! {
            "double": 1.5,
            "nan": f64::NAN,
            "inf": f64::INFINITY,
            "ninf": f64::NEG_INFINITY,
            "string": "café",
            "empty": "",
            "document": { "inner": { "deep": [1_i32, { "x": "y" }] } },
            "array": [1_i32, 2_i64, "three", [], {}],
            "binary": Binary { subtype: BinarySubtype::Generic, bytes: vec![0, 255, 7] },
            "uuid": Binary { subtype: BinarySubtype::Uuid, bytes: vec![9; 16] },
            "user": Binary { subtype: BinarySubtype::UserDefined(0x80), bytes: vec![] },
            "undefined": Bson::Undefined,
            "id": ObjectId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]),
            "yes": true,
            "no": false,
            "when": mongodb::bson::DateTime::from_millis(-62135596800000),
            "null": Bson::Null,
            "regex": Regex { pattern: "^a.c$".to_owned().try_into().unwrap(), options: "im".to_owned().try_into().unwrap() },
            "pointer": db_pointer("db.coll", ObjectId::from_bytes([7; 12])).unwrap(),
            "js": Bson::JavaScriptCode("return 1".into()),
            "symbol": Bson::Symbol("sym".into()),
            "scoped": JavaScriptCodeWithScope { code: "x".into(), scope: doc! { "x": 1_i32 } },
            "int32": i32::MIN,
            "ts": Timestamp { time: u32::MAX, increment: 7 },
            "int64": i64::MAX,
            "dec": "1.10E-3".parse::<Decimal128>().unwrap(),
            "max": Bson::MaxKey,
            "min": Bson::MinKey,
        }
    }

    fn same(a: &Document, b: &Document) -> bool {
        // NaN != NaN, so compare through the bytes.
        RawDocumentBuf::try_from(a).unwrap().into_bytes() == RawDocumentBuf::try_from(b).unwrap().into_bytes()
    }

    #[test]
    fn every_kind_survives_both_encodings() {
        let original = every_kind();
        let request = Flat::preorder(&original);
        assert!(same(&request.to_document().unwrap(), &original));
        let reply = Flat::from_document(&original);
        assert!(same(&reply.from_bfs().unwrap(), &original));
        assert_eq!(request.len(), reply.len());
    }

    #[test]
    fn replies_are_breadth_first() {
        let reply = Flat::from_document(&doc! { "a": { "b": 1_i32 }, "c": [true] });
        assert_eq!(reply.kinds, vec![Kind::DOCUMENT, Kind::DOCUMENT, Kind::ARRAY, Kind::INT32, Kind::BOOLEAN]);
        assert_eq!((reply.a[0], reply.b[0]), (1, 2));
        assert_eq!((reply.a[1], reply.b[1]), (3, 1));
        assert_eq!((reply.a[2], reply.b[2]), (4, 1));
        assert_eq!(reply.names, vec!["", "a", "c", "b", ""]);
    }

    #[test]
    fn db_pointer_parts_round_trip() {
        let pointer = db_pointer("db.c", ObjectId::from_bytes([3; 12])).unwrap();
        assert_eq!(db_pointer_parts(&pointer), ("db.c".to_owned(), [3; 12]));
    }

    fn one(kind: i64, a: i64, text: &str, blob: Vec<u8>) -> Flat {
        let mut flat = Flat::default();
        flat.push(Kind::DOCUMENT, 1, 0, "");
        let at = flat.push(kind, a, 0, "f");
        flat.texts[at] = text.to_owned();
        flat.blobs[at] = blob;
        flat
    }

    #[test]
    fn bad_requests_are_refused_with_the_field() {
        let cases = [
            one(Kind::INT32, 1 << 31, "", vec![]),
            one(Kind::OBJECT_ID, 0, "", vec![1, 2]),
            one(Kind::DECIMAL128, 0, "1.2.3", vec![]),
            one(Kind::BINARY, 256, "", vec![]),
            one(Kind::REGEX, 0, "no options", vec![]),
            one(Kind::DOUBLE, 9, "", vec![]),
            one(99, 0, "", vec![]),
        ];
        for flat in cases {
            let failure = flat.to_document().unwrap_err();
            assert_eq!(failure.kind, crate::failure::FailureKind::InvalidArgument);
            assert!(failure.message.contains("\"f\""), "{}", failure.message);
        }
    }

    #[test]
    fn structure_errors_are_refused() {
        let mut flat = one(Kind::INT64, 1, "", vec![]);
        flat.a[0] = 2; // claims two fields, has one
        assert!(flat.to_document().is_err());
        let mut flat = one(Kind::INT64, 1, "", vec![]);
        flat.a[0] = 0; // one node left over
        assert!(flat.to_document().is_err());
        let mut flat = one(Kind::INT64, 1, "", vec![]);
        flat.names.pop();
        assert!(flat.to_document().is_err());
        let mut repeated = Flat::default();
        repeated.push(Kind::DOCUMENT, 2, 0, "");
        repeated.push(Kind::NULL, 0, 0, "x");
        repeated.push(Kind::NULL, 0, 0, "x");
        assert!(repeated.to_document().unwrap_err().message.contains("repeated"));
        let mut nul = Flat::default();
        nul.push(Kind::DOCUMENT, 1, 0, "");
        nul.push(Kind::NULL, 0, 0, "a\0b");
        assert!(nul.to_document().is_err());
    }

    #[test]
    fn depth_is_bounded() {
        let mut flat = Flat::default();
        flat.push(Kind::DOCUMENT, 1, 0, "");
        for _ in 0..(MAX_DEPTH + 2) {
            flat.push(Kind::DOCUMENT, 1, 0, "d");
        }
        flat.push(Kind::NULL, 0, 0, "x");
        // the innermost document holds the null; fix its count chain
        let failure = flat.to_document().unwrap_err();
        assert!(failure.message.contains("deeper"), "{}", failure.message);
    }

    #[test]
    fn regex_options_are_sorted_as_bson_requires() {
        let mut flat = one(Kind::REGEX, 0, "a\0xmi", vec![]);
        flat.a[1] = 0;
        let document = flat.to_document().unwrap();
        match document.get("f").unwrap() {
            Bson::RegularExpression(regex) => assert_eq!(regex.options.as_str(), "imx"),
            other => panic!("{other:?}"),
        }
    }
}
