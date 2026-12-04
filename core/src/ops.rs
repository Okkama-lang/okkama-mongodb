//! Operations: one request document in, one reply document (and perhaps a
//! cursor) out. `call` dispatches on the operation's name; see the README
//! for what each one does. Every operation runs under the call's `Limit`
//! (the caller's cancellation and the deadline) and, with a session, holds
//! the session for its duration.

use crate::client::{Mongo, read_preference, write_concern};
use crate::cursor::{Cursor, Inner};
use crate::failure::{Effect, Failure, FailureKind, Outcome};
use crate::request::Request;
use crate::session::{Session, SessionState, poisoned};
use crate::wait::Stop;
use mongodb::bson::{Bson, Document, doc, oid::ObjectId};
use mongodb::options::{
    DeleteManyModel, DeleteOneModel, Hint, IndexOptions, InsertOneModel, ReplaceOneModel, ReturnDocument,
    UpdateManyModel, UpdateModifications, UpdateOneModel, WriteModel,
};
use mongodb::{ClientSession, Collection, Database, IndexModel, Namespace};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, OwnedMutexGuard};

/// What an operation returns.
pub struct Reply {
    pub document: Document,
    pub cursor: Option<Cursor>,
}

impl Reply {
    fn of(document: Document) -> Reply {
        Reply { document, cursor: None }
    }
}

/// The names `call` accepts, with what they may change.
pub fn effect_of(op: &str, request: &Request) -> Option<Effect> {
    Some(match op {
        "ping" | "database_names" | "collection_names" | "find_one" | "find" | "count" | "estimated_count"
        | "distinct" | "list_indexes" => Effect::Read,
        "aggregate" => {
            // $out and $merge write.
            let writes = request
                .value("pipeline")
                .and_then(Bson::as_array)
                .and_then(|stages| stages.last())
                .and_then(Bson::as_document)
                .is_some_and(|stage| stage.contains_key("$out") || stage.contains_key("$merge"));
            if writes { Effect::WriteMany } else { Effect::Read }
        }
        "insert_one"
        | "update_one"
        | "replace_one"
        | "delete_one"
        | "find_one_and_update"
        | "find_one_and_replace"
        | "find_one_and_delete"
        | "create_index"
        | "drop_index"
        | "drop_indexes"
        | "drop_collection"
        | "create_collection"
        | "drop_database" => Effect::Write,
        "insert_many" | "update_many" | "delete_many" | "bulk_write" | "command" => Effect::WriteMany,
        _ => return None,
    })
}

/// Runs operation `op`. `session` routes it through an explicit session.
pub fn call(
    mongo: &Mongo,
    session: Option<&Session>,
    op: &str,
    request: Document,
    stop: Stop,
) -> Result<Reply, Failure> {
    mongo.open(op)?;
    let mut request = request;
    let effect = effect_of(op, &Request::new(request.clone()))
        .ok_or_else(|| Failure::argument(format!("unknown operation {op:?}")))?;
    // A write carries a tag (its comment) so that it can be found and stopped
    // on the server if the caller gives up on it (see `Mongo::interrupt`).
    // A comment the program set is kept; then the write is not stopped.
    let tag = if effect != Effect::Read && op != "command" && !request.contains_key("comment") {
        let tag = format!("okkama-mongodb:{}", ObjectId::new().to_hex());
        request.insert("comment", tag.clone());
        Some(tag)
    } else {
        None
    };
    let request = Request::new(request);
    let limit = mongo.limit(Some(&request), stop)?;
    let messages = mongo.policy.server_messages;
    let state = session.map(|s| s.state.clone());
    let mark = session.map(|s| s.mark.clone());
    let bound = mongo.policy.abort_timeout;
    let result = limit.run(op, effect, async {
        let mut guard: Option<OwnedMutexGuard<SessionState>> = match &state {
            Some(state) => Some(state.clone().lock_owned().await),
            None => None,
        };
        if let (Some(guard), Some(mark)) = (guard.as_mut(), mark.as_ref()) {
            // In a poisoned transaction nothing runs: after its abort the
            // driver would run the operation outside any transaction.
            guard.take_mark(mark);
            if guard.poisoned {
                guard.finish_poisoned(bound).await;
                return Err(poisoned(op));
            }
        }
        let client_session: Option<&mut ClientSession> = match guard.as_mut() {
            Some(guard) => Some(guard.session.as_mut().ok_or_else(|| Failure::closed(op))?),
            None => None,
        };
        let ctx = Ctx { mongo, op, effect, messages, request: &request, session: client_session, state: state.clone() };
        ctx.dispatch().await
    });
    if let Err(failure) = &result
        && matches!(failure.kind, FailureKind::Cancelled | FailureKind::Timeout)
    {
        if let Some(tag) = tag {
            mongo.interrupt(tag);
        }
        if let Some(session) = session {
            session.after_interruption();
        }
    }
    result
}

struct Ctx<'a> {
    mongo: &'a Mongo,
    op: &'a str,
    effect: Effect,
    messages: bool,
    request: &'a Request,
    session: Option<&'a mut ClientSession>,
    state: Option<Arc<Mutex<SessionState>>>,
}

/// Awaits a driver action, through the session when there is one.
macro_rules! act {
    ($ctx:ident, $action:expr) => {{
        let action = $action;
        let result = match $ctx.session.as_deref_mut() {
            Some(session) => action.session(session).await,
            None => action.await,
        };
        result.map_err(|e| $ctx.fail(&e))
    }};
}

/// Applies optional settings to a driver action builder.
macro_rules! opt {
    ($action:ident, $value:expr, $setter:ident) => {
        if let Some(value) = $value {
            $action = $action.$setter(value);
        }
    };
}

impl Ctx<'_> {
    fn fail(&self, error: &mongodb::error::Error) -> Failure {
        Failure::from_driver(self.op, error, self.effect, self.messages)
    }

    fn database(&self) -> Result<Database, Failure> {
        Ok(self.mongo.client.database(&self.request.text("db")?))
    }

    fn collection(&self) -> Result<Collection<Document>, Failure> {
        Ok(self.database()?.collection::<Document>(&self.request.text("collection")?))
    }

    fn max_time(&self) -> Result<Option<Duration>, Failure> {
        Ok(self.request.count("max_time_ms")?.map(Duration::from_millis))
    }

    fn hint(&self) -> Result<Option<Hint>, Failure> {
        Ok(match self.request.value("hint") {
            None => None,
            Some(Bson::String(name)) => Some(Hint::Name(name.clone())),
            Some(Bson::Document(keys)) => Some(Hint::Keys(keys.clone())),
            Some(_) => return Err(Failure::argument("request field \"hint\" must be an index name or key document")),
        })
    }

    fn update(&self) -> Result<UpdateModifications, Failure> {
        match self.request.value("update") {
            Some(Bson::Document(update)) => Ok(UpdateModifications::Document(update.clone())),
            Some(Bson::Array(_)) => Ok(UpdateModifications::Pipeline(self.request.documents("update")?)),
            _ => Err(Failure::argument("request field \"update\" must be a document or a pipeline")),
        }
    }

    fn concern(&self) -> Result<Option<mongodb::options::WriteConcern>, Failure> {
        self.request.optional_document("write_concern")?.map(|d| write_concern(&d)).transpose()
    }

    fn preference(&self) -> Result<Option<mongodb::options::SelectionCriteria>, Failure> {
        self.request.optional_text("read_preference")?.map(|m| read_preference(&m)).transpose()
    }

    fn comment(&self) -> Option<Bson> {
        self.request.value("comment").cloned()
    }

    fn batch_size(&self) -> Result<Option<u32>, Failure> {
        self.request
            .count("batch_size")?
            .map(|n| u32::try_from(n).map_err(|_| Failure::argument("batch_size is too large")))
            .transpose()
    }

    async fn dispatch(mut self) -> Result<Reply, Failure> {
        match self.op {
            "ping" => {
                let db = self.mongo.client.database("admin");
                let reply = act!(self, db.run_command(doc! { "ping": 1 }))?;
                Ok(Reply::of(doc! { "reply": reply }))
            }
            "database_names" => {
                let names = act!(self, self.mongo.client.list_database_names())?;
                Ok(Reply::of(doc! { "names": names }))
            }
            "collection_names" => {
                let db = self.database()?;
                let names = act!(self, db.list_collection_names())?;
                Ok(Reply::of(doc! { "names": names }))
            }
            "command" => {
                let db = self.database()?;
                let command = self.request.required_document("command")?;
                let preference = self.preference()?;
                let mut action = db.run_command(command);
                opt!(action, preference, selection_criteria);
                let reply = act!(self, action)?;
                Ok(Reply::of(doc! { "reply": reply }))
            }
            "create_collection" => {
                let db = self.database()?;
                let name = self.request.text("collection")?;
                act!(self, db.create_collection(name))?;
                Ok(Reply::of(doc! {}))
            }
            "drop_collection" => {
                let coll = self.collection()?;
                act!(self, coll.drop())?;
                Ok(Reply::of(doc! {}))
            }
            "drop_database" => {
                let db = self.database()?;
                act!(self, db.drop())?;
                Ok(Reply::of(doc! {}))
            }
            "insert_one" => {
                let coll = self.collection()?;
                let mut document = self.request.required_document("document")?;
                // The id is chosen here, so a failure can still name it.
                let id = ensure_id(&mut document);
                let mut action = coll.insert_one(document);
                opt!(action, self.concern()?, write_concern);
                opt!(action, self.comment(), comment);
                match act!(self, action) {
                    Ok(result) => Ok(Reply::of(doc! { "id": result.inserted_id })),
                    Err(mut failure) => {
                        // With an unknown outcome the program can look the id up.
                        failure.details.insert("ids", vec![id]);
                        Err(failure)
                    }
                }
            }
            "insert_many" => self.insert_many().await,
            "find_one" => {
                let coll = self.collection()?;
                let filter = self.request.filter("filter")?;
                let mut action = coll.find_one(filter);
                opt!(action, self.request.optional_document("projection")?, projection);
                opt!(action, self.request.optional_document("sort")?, sort);
                opt!(action, self.request.count("skip")?, skip);
                opt!(action, self.max_time()?, max_time);
                opt!(action, self.hint()?, hint);
                opt!(action, self.comment(), comment);
                opt!(action, self.preference()?, selection_criteria);
                let found = act!(self, action)?;
                Ok(Reply::of(match found {
                    Some(document) => doc! { "document": document },
                    None => doc! {},
                }))
            }
            "find" => {
                let coll = self.collection()?;
                let filter = self.request.filter("filter")?;
                let mut action = coll.find(filter);
                opt!(action, self.request.optional_document("projection")?, projection);
                opt!(action, self.request.optional_document("sort")?, sort);
                opt!(action, self.request.count("skip")?, skip);
                opt!(action, self.request.int("limit")?, limit);
                opt!(action, self.batch_size()?, batch_size);
                opt!(action, self.max_time()?, max_time);
                opt!(action, self.hint()?, hint);
                opt!(action, self.comment(), comment);
                opt!(action, self.preference()?, selection_criteria);
                opt!(action, self.request.boolean("allow_disk_use")?, allow_disk_use);
                let inner = match self.session.as_deref_mut() {
                    Some(session) => Inner::InSession(
                        action.session(session).await.map_err(|e| self.fail(&e))?,
                        self.state.clone().expect("a session has its state"),
                    ),
                    None => Inner::Plain(action.await.map_err(|e| self.fail(&e))?),
                };
                Ok(Reply {
                    document: doc! {},
                    cursor: Some(Cursor::new(inner, self.messages, self.mongo.policy.operation_timeout)),
                })
            }
            "aggregate" => {
                let pipeline = self.request.documents("pipeline")?;
                // Without a collection the pipeline runs on the database
                // ($currentOp, $documents, ...).
                let db = self.database()?;
                let coll = if self.request.has("collection") { Some(self.collection()?) } else { None };
                let mut action = match &coll {
                    Some(coll) => coll.aggregate(pipeline),
                    None => db.aggregate(pipeline),
                };
                opt!(action, self.batch_size()?, batch_size);
                opt!(action, self.max_time()?, max_time);
                opt!(action, self.hint()?, hint);
                opt!(action, self.comment(), comment);
                opt!(action, self.preference()?, selection_criteria);
                opt!(action, self.request.boolean("allow_disk_use")?, allow_disk_use);
                opt!(action, self.concern()?, write_concern);
                let inner = match self.session.as_deref_mut() {
                    Some(session) => Inner::InSession(
                        action.session(session).await.map_err(|e| self.fail(&e))?,
                        self.state.clone().expect("a session has its state"),
                    ),
                    None => Inner::Plain(action.await.map_err(|e| self.fail(&e))?),
                };
                Ok(Reply {
                    document: doc! {},
                    cursor: Some(Cursor::new(inner, self.messages, self.mongo.policy.operation_timeout)),
                })
            }
            "update_one" | "update_many" => {
                let coll = self.collection()?;
                let filter = self.request.required_document("filter")?;
                let update = self.update()?;
                let result = if self.op == "update_one" {
                    let mut action = coll.update_one(filter, update);
                    opt!(action, self.request.boolean("upsert")?, upsert);
                    opt!(action, self.array_filters()?, array_filters);
                    opt!(action, self.hint()?, hint);
                    opt!(action, self.concern()?, write_concern);
                    opt!(action, self.comment(), comment);
                    act!(self, action)?
                } else {
                    let mut action = coll.update_many(filter, update);
                    opt!(action, self.request.boolean("upsert")?, upsert);
                    opt!(action, self.array_filters()?, array_filters);
                    opt!(action, self.hint()?, hint);
                    opt!(action, self.concern()?, write_concern);
                    opt!(action, self.comment(), comment);
                    act!(self, action)?
                };
                Ok(Reply::of(update_reply(result.matched_count, result.modified_count, result.upserted_id)))
            }
            "replace_one" => {
                let coll = self.collection()?;
                let filter = self.request.required_document("filter")?;
                let replacement = self.request.required_document("replacement")?;
                let mut action = coll.replace_one(filter, replacement);
                opt!(action, self.request.boolean("upsert")?, upsert);
                opt!(action, self.hint()?, hint);
                opt!(action, self.concern()?, write_concern);
                opt!(action, self.comment(), comment);
                let result = act!(self, action)?;
                Ok(Reply::of(update_reply(result.matched_count, result.modified_count, result.upserted_id)))
            }
            "delete_one" | "delete_many" => {
                let coll = self.collection()?;
                let filter = self.request.required_document("filter")?;
                let result = if self.op == "delete_one" {
                    let mut action = coll.delete_one(filter);
                    opt!(action, self.hint()?, hint);
                    opt!(action, self.concern()?, write_concern);
                    opt!(action, self.comment(), comment);
                    act!(self, action)?
                } else {
                    let mut action = coll.delete_many(filter);
                    opt!(action, self.hint()?, hint);
                    opt!(action, self.concern()?, write_concern);
                    opt!(action, self.comment(), comment);
                    act!(self, action)?
                };
                Ok(Reply::of(doc! { "deleted": result.deleted_count as i64 }))
            }
            "count" => {
                let coll = self.collection()?;
                let mut action = coll.count_documents(self.request.filter("filter")?);
                opt!(action, self.request.count("skip")?, skip);
                opt!(action, self.request.count("limit")?, limit);
                opt!(action, self.max_time()?, max_time);
                opt!(action, self.hint()?, hint);
                opt!(action, self.comment(), comment);
                opt!(action, self.preference()?, selection_criteria);
                let count = act!(self, action)?;
                Ok(Reply::of(doc! { "count": count as i64 }))
            }
            "estimated_count" => {
                let coll = self.collection()?;
                let mut action = coll.estimated_document_count();
                opt!(action, self.max_time()?, max_time);
                opt!(action, self.comment(), comment);
                // Runs outside any session (the driver has no session form).
                if self.session.is_some() {
                    return Err(Failure::argument("estimated_count: not available in a session; use count"));
                }
                let count = action.await.map_err(|e| self.fail(&e))?;
                Ok(Reply::of(doc! { "count": count as i64 }))
            }
            "distinct" => {
                let coll = self.collection()?;
                let field = self.request.text("field")?;
                let mut action = coll.distinct(field, self.request.filter("filter")?);
                opt!(action, self.max_time()?, max_time);
                opt!(action, self.comment(), comment);
                opt!(action, self.preference()?, selection_criteria);
                let values = act!(self, action)?;
                Ok(Reply::of(doc! { "values": values }))
            }
            "find_one_and_update" | "find_one_and_replace" | "find_one_and_delete" => self.find_and_modify().await,
            "create_index" => {
                let coll = self.collection()?;
                let keys = self.request.required_document("keys")?;
                let options = self.index_options()?;
                let model = IndexModel::builder().keys(keys).options(options).build();
                let mut action = coll.create_index(model);
                opt!(action, self.concern()?, write_concern);
                let result = act!(self, action)?;
                Ok(Reply::of(doc! { "name": result.index_name }))
            }
            "list_indexes" => {
                let coll = self.collection()?;
                // listIndexes is small: read it whole through the raw command,
                // so every field of the index specification comes back.
                let db = self.database()?;
                let action = db.run_cursor_command(doc! { "listIndexes": coll.name() });
                let (op, effect, messages) = (self.op, self.effect, self.messages);
                let fail = |e: mongodb::error::Error| Failure::from_driver(op, &e, effect, messages);
                let mut documents = Vec::new();
                match self.session.as_deref_mut() {
                    Some(session) => {
                        let mut cursor = action.session(&mut *session).await.map_err(fail)?;
                        while cursor.advance(&mut *session).await.map_err(fail)? {
                            documents.push(Bson::Document(raw(cursor.current())?));
                        }
                    }
                    None => {
                        let mut cursor = action.await.map_err(fail)?;
                        while cursor.advance().await.map_err(fail)? {
                            documents.push(Bson::Document(raw(cursor.current())?));
                        }
                    }
                }
                Ok(Reply::of(doc! { "indexes": documents }))
            }
            "drop_index" => {
                let coll = self.collection()?;
                let name = self.request.text("name")?;
                let mut action = coll.drop_index(name);
                opt!(action, self.concern()?, write_concern);
                act!(self, action)?;
                Ok(Reply::of(doc! {}))
            }
            "drop_indexes" => {
                let coll = self.collection()?;
                let mut action = coll.drop_indexes();
                opt!(action, self.concern()?, write_concern);
                act!(self, action)?;
                Ok(Reply::of(doc! {}))
            }
            "bulk_write" => self.bulk_write().await,
            other => Err(Failure::argument(format!("unknown operation {other:?}"))),
        }
    }

    fn array_filters(&self) -> Result<Option<Vec<Document>>, Failure> {
        if self.request.has("array_filters") { self.request.documents("array_filters").map(Some) } else { Ok(None) }
    }

    fn index_options(&self) -> Result<IndexOptions, Failure> {
        let options = Request::new(self.request.filter("options")?);
        let mut built = IndexOptions::default();
        built.name = options.optional_text("name")?;
        built.unique = options.boolean("unique")?;
        built.sparse = options.boolean("sparse")?;
        built.hidden = options.boolean("hidden")?;
        built.expire_after = options.count("expire_after_seconds")?.map(Duration::from_secs);
        built.partial_filter_expression = options.optional_document("partial_filter")?;
        built.default_language = options.optional_text("default_language")?;
        built.weights = options.optional_document("weights")?;
        Ok(built)
    }

    async fn insert_many(mut self) -> Result<Reply, Failure> {
        let coll = self.collection()?;
        let mut documents = self.request.documents("documents")?;
        if documents.is_empty() {
            return Err(Failure::argument("insert_many: no documents"));
        }
        // Ids are chosen here (as the driver would), so that a partial
        // failure can say which documents went in.
        let ids: Vec<Bson> = documents.iter_mut().map(ensure_id).collect();
        let ordered = self.request.boolean("ordered")?.unwrap_or(true);
        let mut action = coll.insert_many(documents).ordered(ordered);
        opt!(action, self.concern()?, write_concern);
        opt!(action, self.comment(), comment);
        let result = match self.session.as_deref_mut() {
            Some(session) => action.session(session).await,
            None => action.await,
        };
        match result {
            Ok(_) => Ok(Reply::of(doc! { "ids": ids })),
            Err(error) => {
                let mut failure = self.fail(&error);
                if let mongodb::error::ErrorKind::InsertMany(many) = error.kind.as_ref() {
                    let failed: Vec<usize> = many.write_errors.iter().flatten().map(|e| e.index).collect();
                    let first = failed.iter().copied().min();
                    let inserted: Vec<Bson> = (0..ids.len())
                        .filter(|index| {
                            !failed.contains(index) && (!ordered || first.is_none_or(|first| *index < first))
                        })
                        .map(|index| Bson::Int64(index as i64))
                        .collect();
                    if many.write_errors.is_none() {
                        // Only a write concern error: every document is on the primary.
                        failure.outcome = Outcome::Applied;
                    }
                    failure.details.insert("inserted", inserted);
                }
                failure.details.insert("ids", ids);
                Err(failure)
            }
        }
    }

    async fn find_and_modify(mut self) -> Result<Reply, Failure> {
        let coll = self.collection()?;
        let filter = self.request.required_document("filter")?;
        let after = if self.request.boolean("return_after")?.unwrap_or(false) {
            ReturnDocument::After
        } else {
            ReturnDocument::Before
        };
        let projection = self.request.optional_document("projection")?;
        let sort = self.request.optional_document("sort")?;
        let upsert = self.request.boolean("upsert")?;
        let concern = self.concern()?;
        let max_time = self.max_time()?;
        let found = match self.op {
            "find_one_and_update" => {
                let mut action = coll.find_one_and_update(filter, self.update()?).return_document(after);
                opt!(action, projection, projection);
                opt!(action, sort, sort);
                opt!(action, upsert, upsert);
                opt!(action, concern, write_concern);
                opt!(action, max_time, max_time);
                opt!(action, self.comment(), comment);
                opt!(action, self.array_filters()?, array_filters);
                act!(self, action)?
            }
            "find_one_and_replace" => {
                let replacement = self.request.required_document("replacement")?;
                let mut action = coll.find_one_and_replace(filter, replacement).return_document(after);
                opt!(action, projection, projection);
                opt!(action, sort, sort);
                opt!(action, upsert, upsert);
                opt!(action, concern, write_concern);
                opt!(action, max_time, max_time);
                opt!(action, self.comment(), comment);
                act!(self, action)?
            }
            _ => {
                let mut action = coll.find_one_and_delete(filter);
                opt!(action, projection, projection);
                opt!(action, sort, sort);
                opt!(action, concern, write_concern);
                opt!(action, max_time, max_time);
                opt!(action, self.comment(), comment);
                act!(self, action)?
            }
        };
        Ok(Reply::of(match found {
            Some(document) => doc! { "document": document },
            None => doc! {},
        }))
    }

    async fn bulk_write(mut self) -> Result<Reply, Failure> {
        let writes = self.request.documents("writes")?;
        if writes.is_empty() {
            return Err(Failure::argument("bulk_write: no writes"));
        }
        let mut models = Vec::with_capacity(writes.len());
        let mut ids = Vec::with_capacity(writes.len());
        for (index, write) in writes.into_iter().enumerate() {
            let (model, id) = write_model(write)
                .map_err(|f| Failure::argument(format!("bulk_write: write {index}: {}", f.message)))?;
            models.push(model);
            ids.push(id);
        }
        let ordered = self.request.boolean("ordered")?.unwrap_or(true);
        let mut action = self.mongo.client.bulk_write(models).ordered(ordered).verbose_results();
        opt!(action, self.concern()?, write_concern);
        opt!(action, self.comment(), comment);
        let result = match self.session.as_deref_mut() {
            Some(session) => action.session(session).await,
            None => action.await,
        };
        match result {
            Ok(result) => Ok(Reply::of(bulk_reply(&result))),
            Err(error) => {
                let mut failure = self.fail(&error);
                if let mongodb::error::ErrorKind::BulkWrite(bulk) = error.kind.as_ref() {
                    if let Some(mongodb::error::PartialBulkWriteResult::Verbose(partial)) = &bulk.partial_result {
                        failure.details.insert("partial", bulk_reply(partial));
                    }
                    if bulk.write_errors.is_empty()
                        && !bulk.write_concern_errors.is_empty()
                        && failure.outcome == Outcome::Partial
                    {
                        failure.outcome = Outcome::Applied;
                    }
                }
                // The ids of the inserts (null for other writes), so that the
                // program can look them up after an unknown outcome.
                failure.details.insert("ids", ids.into_iter().map(|id| id.unwrap_or(Bson::Null)).collect::<Vec<_>>());
                Err(failure)
            }
        }
    }
}

fn raw(document: &mongodb::bson::RawDocument) -> Result<Document, Failure> {
    Document::try_from(document)
        .map_err(|_| Failure::new(FailureKind::Internal, Outcome::NotApplied, "a reply document could not be read"))
}

/// The document's `_id`, adding a new ObjectId first when it has none.
fn ensure_id(document: &mut Document) -> Bson {
    if let Some(id) = document.get("_id") {
        return id.clone();
    }
    let id = Bson::ObjectId(ObjectId::new());
    // _id first, as the server would store it.
    let mut with_id = doc! { "_id": id.clone() };
    with_id.extend(std::mem::take(document));
    *document = with_id;
    id
}

fn update_reply(matched: u64, modified: u64, upserted: Option<Bson>) -> Document {
    let mut reply = doc! { "matched": matched as i64, "modified": modified as i64 };
    if let Some(id) = upserted {
        reply.insert("upserted_id", id);
    }
    reply
}

fn namespace(write: &Request) -> Result<Namespace, Failure> {
    Ok(Namespace { db: write.text("db")?, coll: write.text("collection")? })
}

/// One write of a bulk write: `{kind, db, collection, ...}`.
fn write_model(write: Document) -> Result<(WriteModel, Option<Bson>), Failure> {
    let write = Request::new(write);
    let ns = namespace(&write)?;
    let kind = write.text("kind")?;
    let update = || -> Result<UpdateModifications, Failure> {
        match write.value("update") {
            Some(Bson::Document(update)) => Ok(UpdateModifications::Document(update.clone())),
            Some(Bson::Array(_)) => Ok(UpdateModifications::Pipeline(write.documents("update")?)),
            _ => Err(Failure::argument("\"update\" must be a document or a pipeline")),
        }
    };
    let array_filters = || -> Result<Option<Vec<Bson>>, Failure> {
        if write.has("array_filters") {
            Ok(Some(write.documents("array_filters")?.into_iter().map(Bson::Document).collect()))
        } else {
            Ok(None)
        }
    };
    Ok(match kind.as_str() {
        "insert_one" => {
            let mut document = write.required_document("document")?;
            let id = ensure_id(&mut document);
            (WriteModel::InsertOne(InsertOneModel::builder().namespace(ns).document(document).build()), Some(id))
        }
        "update_one" => {
            let mut model = UpdateOneModel::builder()
                .namespace(ns)
                .filter(write.required_document("filter")?)
                .update(update()?)
                .build();
            model.upsert = write.boolean("upsert")?;
            model.array_filters = array_filters()?;
            (WriteModel::UpdateOne(model), None)
        }
        "update_many" => {
            let mut model = UpdateManyModel::builder()
                .namespace(ns)
                .filter(write.required_document("filter")?)
                .update(update()?)
                .build();
            model.upsert = write.boolean("upsert")?;
            model.array_filters = array_filters()?;
            (WriteModel::UpdateMany(model), None)
        }
        "replace_one" => {
            let mut model = ReplaceOneModel::builder()
                .namespace(ns)
                .filter(write.required_document("filter")?)
                .replacement(write.required_document("replacement")?)
                .build();
            model.upsert = write.boolean("upsert")?;
            (WriteModel::ReplaceOne(model), None)
        }
        "delete_one" => (
            WriteModel::DeleteOne(
                DeleteOneModel::builder().namespace(ns).filter(write.required_document("filter")?).build(),
            ),
            None,
        ),
        "delete_many" => (
            WriteModel::DeleteMany(
                DeleteManyModel::builder().namespace(ns).filter(write.required_document("filter")?).build(),
            ),
            None,
        ),
        _ => return Err(Failure::argument("an unknown write kind")),
    })
}

/// Summary counts and, per write index, what happened.
fn bulk_reply(result: &mongodb::results::VerboseBulkWriteResult) -> Document {
    let summary = &result.summary;
    let mut results = Vec::new();
    let mut indexes: Vec<usize> = result
        .insert_results
        .keys()
        .chain(result.update_results.keys())
        .chain(result.delete_results.keys())
        .copied()
        .collect();
    indexes.sort_unstable();
    for index in indexes {
        let mut entry = doc! { "index": index as i64 };
        if let Some(insert) = result.insert_results.get(&index) {
            entry.insert("inserted_id", insert.inserted_id.clone());
        } else if let Some(update) = result.update_results.get(&index) {
            entry.insert("matched", update.matched_count as i64);
            entry.insert("modified", update.modified_count as i64);
            if let Some(id) = &update.upserted_id {
                entry.insert("upserted_id", id.clone());
            }
        } else if let Some(delete) = result.delete_results.get(&index) {
            entry.insert("deleted", delete.deleted_count as i64);
        }
        results.push(Bson::Document(entry));
    }
    doc! {
        "inserted": summary.inserted_count,
        "matched": summary.matched_count,
        "modified": summary.modified_count,
        "upserted": summary.upserted_count,
        "deleted": summary.deleted_count,
        "results": results,
    }
}
