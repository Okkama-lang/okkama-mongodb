//! Typed reads of a request document. Every request from the Okkama side is
//! one BSON document; a field of the wrong type is `invalid_argument` and
//! names the field.

use crate::failure::Failure;
use mongodb::bson::{Bson, Document};

pub struct Request {
    document: Document,
}

fn wrong(key: &str, what: &str) -> Failure {
    Failure::argument(format!("request field {key:?} must be {what}"))
}

impl Request {
    pub fn new(document: Document) -> Request {
        Request { document }
    }

    pub fn document(&self) -> &Document {
        &self.document
    }

    pub fn has(&self, key: &str) -> bool {
        self.document.contains_key(key)
    }

    pub fn optional_text(&self, key: &str) -> Result<Option<String>, Failure> {
        match self.document.get(key) {
            None => Ok(None),
            Some(Bson::String(s)) => Ok(Some(s.clone())),
            Some(_) => Err(wrong(key, "a string")),
        }
    }

    pub fn text(&self, key: &str) -> Result<String, Failure> {
        self.optional_text(key)?.ok_or_else(|| Failure::argument(format!("request field {key:?} is missing")))
    }

    pub fn int(&self, key: &str) -> Result<Option<i64>, Failure> {
        match self.document.get(key) {
            None => Ok(None),
            Some(Bson::Int32(n)) => Ok(Some(i64::from(*n))),
            Some(Bson::Int64(n)) => Ok(Some(*n)),
            Some(_) => Err(wrong(key, "an integer")),
        }
    }

    pub fn count(&self, key: &str) -> Result<Option<u64>, Failure> {
        match self.int(key)? {
            None => Ok(None),
            Some(n) => u64::try_from(n).map(Some).map_err(|_| wrong(key, "a non-negative integer")),
        }
    }

    pub fn boolean(&self, key: &str) -> Result<Option<bool>, Failure> {
        match self.document.get(key) {
            None => Ok(None),
            Some(Bson::Boolean(b)) => Ok(Some(*b)),
            Some(_) => Err(wrong(key, "a boolean")),
        }
    }

    pub fn optional_document(&self, key: &str) -> Result<Option<Document>, Failure> {
        match self.document.get(key) {
            None => Ok(None),
            Some(Bson::Document(d)) => Ok(Some(d.clone())),
            Some(_) => Err(wrong(key, "a document")),
        }
    }

    /// A document, or an empty one when absent (filters).
    pub fn filter(&self, key: &str) -> Result<Document, Failure> {
        Ok(self.optional_document(key)?.unwrap_or_default())
    }

    pub fn required_document(&self, key: &str) -> Result<Document, Failure> {
        self.optional_document(key)?.ok_or_else(|| Failure::argument(format!("request field {key:?} is missing")))
    }

    pub fn documents(&self, key: &str) -> Result<Vec<Document>, Failure> {
        match self.document.get(key) {
            None => Err(Failure::argument(format!("request field {key:?} is missing"))),
            Some(Bson::Array(items)) => items
                .iter()
                .map(|item| match item {
                    Bson::Document(d) => Ok(d.clone()),
                    _ => Err(wrong(key, "an array of documents")),
                })
                .collect(),
            Some(_) => Err(wrong(key, "an array of documents")),
        }
    }

    pub fn value(&self, key: &str) -> Option<&Bson> {
        self.document.get(key)
    }
}
