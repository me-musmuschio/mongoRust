//! Storage engine for MongoRust:
//! - collection documents stored in an in-memory map + append-only BSON journal on disk
//! - indexes (sorted maps keyed by index key), unique enforcement, TTL indexes
//! - snapshot-isolation transactions (single node)
//! - capped in-memory oplog

use crate::bsonutil::{as_i64, cmp_bson, get_path_value, matches_filter, set_path, unset_path, BsonKey};
use bson::{doc, Bson, Document};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{self, Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

const REC_INSERT: u8 = b'I';
const REC_UPDATE: u8 = b'U';
const REC_DELETE: u8 = b'D';

#[derive(Debug, Clone)]
pub struct StorageError {
    pub code: i32,
    pub message: String,
}

impl StorageError {
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self { code, message: message.into() }
    }
    pub fn duplicate_key(msg: impl Into<String>) -> Self {
        Self::new(11000, msg)
    }
    pub fn write_conflict() -> Self {
        Self::new(112, "WriteConflict: transaction conflicted with another write")
    }
    pub fn no_transaction() -> Self {
        Self::new(251, "NoSuchTransaction: transaction was not found")
    }
}

#[derive(Clone, Debug)]
pub struct IndexSpec {
    pub name: String,
    pub keys: Vec<(String, i32)>,
    pub unique: bool,
    pub sparse: bool,
    pub expire_after_seconds: Option<i64>,
}

impl IndexSpec {
    pub fn to_doc(&self) -> Document {
        let mut key = Document::new();
        for (f, d) in &self.keys {
            key.insert(f.clone(), *d);
        }
        let mut d = doc! { "name": self.name.clone(), "key": key, "v": 2i32 };
        if self.unique {
            d.insert("unique", true);
        }
        if self.sparse {
            d.insert("sparse", true);
        }
        if let Some(s) = self.expire_after_seconds {
            d.insert("expireAfterSeconds", s);
        }
        d
    }

    pub fn from_doc(d: &Document) -> Option<Self> {
        let name = d.get_str("name").ok()?.to_string();
        let key = d.get_document("key").ok()?;
        let mut keys = Vec::new();
        for (f, v) in key.iter() {
            let dir = as_i64(v).unwrap_or(1) as i32;
            keys.push((f.clone(), if dir < 0 { -1 } else { 1 }));
        }
        Some(Self {
            name,
            keys,
            unique: d.get_bool("unique").unwrap_or(false),
            sparse: d.get_bool("sparse").unwrap_or(false),
            expire_after_seconds: d.get("expireAfterSeconds").and_then(as_i64),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct IndexKey(pub Vec<BsonKey>);

#[derive(Clone, Default)]
pub struct CollectionData {
    pub docs: Vec<Option<Document>>,
    pub id_map: BTreeMap<BsonKey, usize>,
    pub indexes: Vec<IndexSpec>,
    pub index_data: BTreeMap<String, BTreeMap<IndexKey, BTreeSet<BsonKey>>>,
    pub dirty: bool,
}

impl CollectionData {
    pub fn iter_docs(&self) -> impl Iterator<Item = &Document> {
        self.docs.iter().filter_map(|d| d.as_ref())
    }

    pub fn len(&self) -> usize {
        self.id_map.len()
    }

    fn index_keys(spec: &IndexSpec, doc: &Document) -> Vec<IndexKey> {
        let mut out = Vec::new();
        if spec.keys.len() == 1 {
            let field = &spec.keys[0].0;
            match get_path_value(doc, field) {
                None => {
                    if spec.sparse {
                        return out;
                    }
                    out.push(IndexKey(vec![BsonKey(Bson::Null)]));
                }
                Some(Bson::Array(arr)) => {
                    if arr.is_empty() {
                        if !spec.sparse {
                            out.push(IndexKey(vec![BsonKey(Bson::Null)]));
                        }
                    } else {
                        for el in arr {
                            out.push(IndexKey(vec![BsonKey(el)]));
                        }
                    }
                }
                Some(v) => out.push(IndexKey(vec![BsonKey(v)])),
            }
        } else {
            let mut vals = Vec::new();
            for (field, _) in &spec.keys {
                match get_path_value(doc, field) {
                    Some(v) => vals.push(BsonKey(v)),
                    None => {
                        if spec.sparse {
                            return out;
                        }
                        vals.push(BsonKey(Bson::Null));
                    }
                }
            }
            out.push(IndexKey(vals));
        }
        out
    }

    fn add_doc_to_indexes(&mut self, id: &BsonKey, doc: &Document) {
        for spec in &self.indexes {
            for key in Self::index_keys(spec, doc) {
                if let Some(map) = self.index_data.get_mut(&spec.name) {
                    map.entry(key).or_default().insert(id.clone());
                }
            }
        }
    }

    fn remove_doc_from_indexes(&mut self, id: &BsonKey, doc: &Document) {
        for spec in &self.indexes {
            for key in Self::index_keys(spec, doc) {
                if let Some(map) = self.index_data.get_mut(&spec.name) {
                    let empty = if let Some(set) = map.get_mut(&key) {
                        set.remove(id);
                        set.is_empty()
                    } else {
                        false
                    };
                    if empty {
                        map.remove(&key);
                    }
                }
            }
        }
    }

    fn rebuild_indexes(&mut self) {
        self.index_data.clear();
        for spec in &self.indexes {
            self.index_data.insert(spec.name.clone(), BTreeMap::new());
        }
        let ids: Vec<(BsonKey, Document)> = self
            .iter_docs()
            .filter_map(|d| d.get("_id").map(|id| (BsonKey(id.clone()), d.clone())))
            .collect();
        for (id, doc) in ids {
            self.add_doc_to_indexes(&id, &doc);
        }
    }

    fn check_unique(&self, id: &BsonKey, doc: &Document, skip_index: Option<&str>) -> Result<(), StorageError> {
        for spec in &self.indexes {
            if !spec.unique {
                continue;
            }
            if let Some(skip) = skip_index {
                if skip == spec.name {
                    continue;
                }
            }
            if let Some(map) = self.index_data.get(&spec.name) {
                for key in Self::index_keys(spec, doc) {
                    if let Some(set) = map.get(&key) {
                        if set.iter().any(|existing| existing != id) {
                            return Err(StorageError::duplicate_key(format!(
                                "E11000 duplicate key error collection index: {} dup key: {:?}",
                                spec.name, key
                            )));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn insert_doc(&mut self, mut doc: Document) -> Result<Bson, StorageError> {
        if !doc.contains_key("_id") {
            doc.insert("_id", Bson::ObjectId(bson::oid::ObjectId::new()));
        }
        let id = doc.get("_id").cloned().unwrap_or(Bson::Null);
        let id_key = BsonKey(id.clone());
        if self.id_map.contains_key(&id_key) {
            return Err(StorageError::duplicate_key(format!(
                "E11000 duplicate key error collection index: _id_ dup key: {:?}",
                id
            )));
        }
        if let Err(e) = self.check_unique(&id_key, &doc, None) {
            return Err(e);
        }
        let pos = self.docs.len();
        self.docs.push(Some(doc.clone()));
        self.id_map.insert(id_key.clone(), pos);
        self.add_doc_to_indexes(&id_key, &doc);
        self.dirty = true;
        Ok(id)
    }

    fn remove_id(&mut self, id: &Bson) -> Option<(usize, Document)> {
        let id_key = BsonKey(id.clone());
        let pos = self.id_map.remove(&id_key)?;
        let doc = self.docs.get_mut(pos).and_then(|slot| slot.take())?;
        self.remove_doc_from_indexes(&id_key, &doc);
        self.dirty = true;
        Some((pos, doc))
    }

    fn replace_at(&mut self, pos: usize, id_key: &BsonKey, old_doc: &Document, new_doc: Document) -> Result<(), StorageError> {
        // unique check ignoring the current position
        self.check_unique_pos(id_key, &new_doc, pos)?;
        self.remove_doc_from_indexes(id_key, old_doc);
        self.docs[pos] = Some(new_doc.clone());
        self.add_doc_to_indexes(id_key, &new_doc);
        self.dirty = true;
        Ok(())
    }

    fn check_unique_pos(&self, id: &BsonKey, doc: &Document, pos: usize) -> Result<(), StorageError> {
        for spec in &self.indexes {
            if !spec.unique {
                continue;
            }
            if let Some(map) = self.index_data.get(&spec.name) {
                for key in Self::index_keys(spec, doc) {
                    if let Some(set) = map.get(&key) {
                        for existing in set.iter() {
                            if existing != id {
                                return Err(StorageError::duplicate_key(format!(
                                    "E11000 duplicate key error collection index: {} dup key: {:?}",
                                    spec.name, key
                                )));
                            }
                            if let Some(epos) = self.id_map.get(existing) {
                                if *epos != pos {
                                    return Err(StorageError::duplicate_key(format!(
                                        "E11000 duplicate key error collection index: {} dup key: {:?}",
                                        spec.name, key
                                    )));
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn add_index_spec(&mut self, spec: IndexSpec) -> Result<(), StorageError> {
        if self.indexes.iter().any(|s| s.name == spec.name) {
            return Ok(());
        }
        // unique validation on existing documents
        if spec.unique {
            let mut seen: BTreeMap<IndexKey, Bson> = BTreeMap::new();
            for d in self.iter_docs() {
                for key in Self::index_keys(&spec, d) {
                    if let Some(prev) = seen.get(&key) {
                        return Err(StorageError::duplicate_key(format!(
                            "E11000 duplicate key error building index {}: {:?} (existing {})",
                            spec.name, key, prev
                        )));
                    }
                    if let Some(id) = d.get("_id") {
                        seen.insert(key, id.clone());
                    }
                }
            }
        }
        self.index_data.insert(spec.name.clone(), BTreeMap::new());
        self.indexes.push(spec.clone());
        let ids: Vec<(BsonKey, Document)> = self
            .iter_docs()
            .filter_map(|d| d.get("_id").map(|id| (BsonKey(id.clone()), d.clone())))
            .collect();
        for (id, d) in ids {
            for key in Self::index_keys(&spec, &d) {
                if let Some(map) = self.index_data.get_mut(&spec.name) {
                    map.entry(key).or_default().insert(id.clone());
                }
            }
        }
        self.dirty = true;
        Ok(())
    }

    fn remove_index_spec(&mut self, name: &str) -> bool {
        let before = self.indexes.len();
        self.indexes.retain(|s| s.name != name);
        self.index_data.remove(name);
        let removed = self.indexes.len() != before;
        if removed {
            self.dirty = true;
        }
        removed
    }
}

#[derive(Default)]
pub struct State {
    pub dbs: BTreeMap<String, BTreeMap<String, CollectionData>>,
    pub version: u64,
}

struct Txn {
    snapshot: State,
    base_version: u64,
    oplog: Vec<Document>,
}

pub struct InsertOutcome {
    pub inserted: Vec<Bson>,
    pub errors: Vec<(usize, StorageError)>,
}

pub struct UpdateOutcome {
    pub matched: i64,
    pub modified: i64,
    pub upserted_id: Option<Bson>,
}

pub struct Storage {
    inner: Arc<RwLock<State>>,
    data_dir: PathBuf,
    txns: Mutex<BTreeMap<i64, Txn>>,
    next_txn: AtomicI64,
    oplog: Mutex<VecDeque<Document>>,
    oplog_seq: AtomicI64,
}

impl Storage {
    pub fn open(data_dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&data_dir)?;
        let state = load_state(&data_dir)?;
        let storage = Self {
            inner: Arc::new(RwLock::new(state)),
            data_dir,
            txns: Mutex::new(BTreeMap::new()),
            next_txn: AtomicI64::new(1),
            oplog: Mutex::new(VecDeque::new()),
            oplog_seq: AtomicI64::new(1),
        };
        // Ensure admin.system.version exists with a sensible FCV document
        storage.ensure_admin_metadata()?;
        Ok(storage)
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    fn ensure_admin_metadata(&self) -> io::Result<()> {
        let mut state = self.inner.write().unwrap();
        let c = get_or_create(&mut state, "admin", "system.version");
        if !c.id_map.contains_key(&BsonKey(Bson::String("featureCompatibilityVersion".into()))) {
            c.insert_doc(doc! { "_id": "featureCompatibilityVersion", "version": "7.0" })
                .map_err(|e| io::Error::new(io::ErrorKind::Other, e.message))?;
            let snapshot = c.clone();
            write_full_journal(&journal_path(&self.data_dir, "admin", "system.version"), &snapshot)?;
            write_index_file(&index_path(&self.data_dir, "admin", "system.version"), &snapshot)?;
        }
        Ok(())
    }

    /// Persist the feature compatibility version in admin.system.version.
    pub fn set_fcv(&self, version: &str) {
        let spec = UpdateSpec {
            doc: doc! { "$set": { "version": version } },
            is_pipeline: false,
        };
        let _ = self.update(
            None,
            "admin",
            "system.version",
            &doc! { "_id": "featureCompatibilityVersion" },
            &spec,
            false,
            true,
        );
    }

    // ---------- database / collection management ----------

    pub fn list_databases(&self) -> Vec<String> {
        let state = self.inner.read().unwrap();
        state.dbs.keys().cloned().collect()
    }

    pub fn list_collections(&self, db: &str) -> Vec<String> {
        let db = canon_name(db);
        let state = self.inner.read().unwrap();
        state.dbs.get(&db).map(|m| m.keys().cloned().collect()).unwrap_or_default()
    }

    pub fn collection_exists(&self, db: &str, coll: &str) -> bool {
        let db = canon_name(db);
        let coll = canon_name(coll);
        let state = self.inner.read().unwrap();
        state.dbs.get(&db).and_then(|m| m.get(&coll)).is_some()
    }

    pub fn create_collection(&self, db: &str, coll: &str) -> io::Result<()> {
        let db = canon_name(db);
        let coll = canon_name(coll);
        {
            let mut state = self.inner.write().unwrap();
            let dbs = state.dbs.entry(db.clone()).or_default();
            if dbs.contains_key(&coll) {
                return Err(io::Error::new(io::ErrorKind::AlreadyExists, "collection already exists"));
            }
            dbs.insert(coll.clone(), CollectionData::default());
        }
        fs::create_dir_all(self.data_dir.join(&db))?;
        let p = journal_path(&self.data_dir, &db, &coll);
        OpenOptions::new().create(true).append(true).open(&p)?;
        write_index_file(&index_path(&self.data_dir, &db, &coll), &CollectionData::default())?;
        Ok(())
    }

    pub fn drop_collection(&self, db: &str, coll: &str) -> io::Result<bool> {
        let db = canon_name(db);
        let coll = canon_name(coll);
        let existed = {
            let mut state = self.inner.write().unwrap();
            state.dbs.get_mut(&db).and_then(|m| m.remove(&coll)).is_some()
        };
        let _ = fs::remove_file(journal_path(&self.data_dir, &db, &coll));
        let _ = fs::remove_file(index_path(&self.data_dir, &db, &coll));
        Ok(existed)
    }

    pub fn drop_database(&self, db: &str) -> io::Result<bool> {
        let db = canon_name(db);
        let existed = {
            let mut state = self.inner.write().unwrap();
            state.dbs.remove(&db).is_some()
        };
        let p = self.data_dir.join(&db);
        if p.exists() {
            let _ = fs::remove_dir_all(&p);
        }
        Ok(existed)
    }

    pub fn rename_collection(&self, db: &str, from: &str, to: &str, drop_target: bool) -> Result<bool, StorageError> {
        let db = canon_name(db);
        let from = canon_name(from);
        let to = canon_name(to);
        let mut state = self.inner.write().unwrap();
        let Some(collections) = state.dbs.get_mut(&db) else {
            return Ok(false);
        };
        if !collections.contains_key(&from) {
            return Ok(false);
        }
        if collections.contains_key(&to) {
            if drop_target {
                collections.remove(&to);
            } else {
                return Err(StorageError::new(48, "target namespace exists"));
            }
        }
        let mut data = collections.remove(&from).unwrap();
        data.dirty = true;
        collections.insert(to.clone(), data.clone());
        drop(state);
        let _ = fs::remove_file(journal_path(&self.data_dir, &db, &from));
        let _ = fs::remove_file(index_path(&self.data_dir, &db, &from));
        write_full_journal(&journal_path(&self.data_dir, &db, &to), &data)
            .map_err(|e| StorageError::new(1, e.to_string()))?;
        write_index_file(&index_path(&self.data_dir, &db, &to), &data)
            .map_err(|e| StorageError::new(1, e.to_string()))?;
        Ok(true)
    }

    // ---------- insert / find / update / delete ----------

    pub fn insert(&self, txn: Option<i64>, db: &str, coll: &str, docs: Vec<Document>, ordered: bool) -> Result<InsertOutcome, StorageError> {
        let db = canon_name(db);
        let coll = canon_name(coll);
        let mut outcome = InsertOutcome { inserted: Vec::new(), errors: Vec::new() };

        if let Some(tid) = txn {
            let mut guard = self.txns.lock().unwrap();
            let t = guard.get_mut(&tid).ok_or_else(StorageError::no_transaction)?;
            let c = get_or_create(&mut t.snapshot, &db, &coll);
            for (i, doc) in docs.into_iter().enumerate() {
                match c.insert_doc(doc) {
                    Ok(id) => {
                        let inserted_doc = c.docs.last().and_then(|d| d.clone()).unwrap_or_default();
                        t.oplog.push(doc! { "op": "i", "ns": format!("{}.{}", db, coll), "o": inserted_doc });
                        outcome.inserted.push(id);
                    }
                    Err(e) => {
                        outcome.errors.push((i, e));
                        if ordered {
                            break;
                        }
                    }
                }
            }
            return Ok(outcome);
        }

        let mut state = self.inner.write().unwrap();
        let c = get_or_create(&mut state, &db, &coll);
        let jpath = journal_path(&self.data_dir, &db, &coll);
        let ns = format!("{}.{}", db, coll);
        let mut inserted_docs: Vec<Document> = Vec::new();
        for (i, doc) in docs.into_iter().enumerate() {
            match c.insert_doc(doc) {
                Ok(id) => {
                    let stored = c.docs.last().and_then(|d| d.clone()).unwrap_or_default();
                    let _ = append_record(&jpath, REC_INSERT, &stored);
                    inserted_docs.push(stored);
                    outcome.inserted.push(id);
                }
                Err(e) => {
                    outcome.errors.push((i, e));
                    if ordered {
                        break;
                    }
                }
            }
        }
        if outcome.inserted.len() > 0 {
            state.version += 1;
        }
        drop(state);
        for d in inserted_docs {
            self.oplog_append("i", &ns, Some(d), None);
        }
        Ok(outcome)
    }

    pub fn find(
        &self,
        txn: Option<i64>,
        db: &str,
        coll: &str,
        filter: &Document,
        sort: Option<&Document>,
        skip: Option<i64>,
        limit: Option<i64>,
        projection: Option<&Document>,
    ) -> Result<Vec<Document>, StorageError> {
        let db = canon_name(db);
        let coll = canon_name(coll);
        if let Some(tid) = txn {
            let guard = self.txns.lock().unwrap();
            let t = guard.get(&tid).ok_or_else(StorageError::no_transaction)?;
            let c = t.snapshot.dbs.get(&db).and_then(|m| m.get(&coll));
            return Ok(run_find(c, filter, sort, skip, limit, projection));
        }
        let state = self.inner.read().unwrap();
        let c = state.dbs.get(&db).and_then(|m| m.get(&coll));
        Ok(run_find(c, filter, sort, skip, limit, projection))
    }

    pub fn count(&self, txn: Option<i64>, db: &str, coll: &str, filter: &Document) -> Result<i64, StorageError> {
        Ok(self.find(txn, db, coll, filter, None, None, None, None)?.len() as i64)
    }

    pub fn distinct(&self, txn: Option<i64>, db: &str, coll: &str, field: &str, filter: &Document) -> Result<Vec<Bson>, StorageError> {
        let docs = self.find(txn, db, coll, filter, None, None, None, None)?;
        let mut out: Vec<Bson> = Vec::new();
        for d in docs {
            if let Some(v) = get_path_value(&d, field) {
                match v {
                    Bson::Array(arr) => {
                        for el in arr {
                            if !out.contains(&el) {
                                out.push(el);
                            }
                        }
                    }
                    other => {
                        if !out.contains(&other) {
                            out.push(other);
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    pub fn update(
        &self,
        txn: Option<i64>,
        db: &str,
        coll: &str,
        filter: &Document,
        update: &UpdateSpec,
        multi: bool,
        upsert: bool,
    ) -> Result<UpdateOutcome, StorageError> {
        let db = canon_name(db);
        let coll = canon_name(coll);

        if let Some(tid) = txn {
            let mut guard = self.txns.lock().unwrap();
            let t = guard.get_mut(&tid).ok_or_else(StorageError::no_transaction)?;
            let c = get_or_create(&mut t.snapshot, &db, &coll);
            let mut changed: Vec<(Bson, Document)> = Vec::new();
            let out = run_update(c, filter, update, multi, upsert, &mut changed)?;
            for (id, doc) in changed {
                let op = if out.upserted_id.is_some() { "i" } else { "u" };
                t.oplog.push(doc! { "op": op, "ns": format!("{}.{}", db, coll), "o2": { "_id": id }, "o": doc });
            }
            return Ok(out);
        }

        let mut state = self.inner.write().unwrap();
        let c = get_or_create(&mut state, &db, &coll);
        let jpath = journal_path(&self.data_dir, &db, &coll);
        let before_keys: BTreeSet<BsonKey> = c.id_map.keys().cloned().collect();
        let mut changed: Vec<(Bson, Document)> = Vec::new();
        let out = run_update(c, filter, update, multi, upsert, &mut changed)?;
        // persist changed/new docs
        let inserted_docs: Vec<Document> = c
            .iter_docs()
            .filter(|d| {
                d.get("_id")
                    .map(|id| !before_keys.contains(&BsonKey(id.clone())))
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        drop(c);
        for d in inserted_docs {
            let _ = append_record(&jpath, REC_INSERT, &d);
        }
        // For updates we rewrite the journal (simple + consistent).
        if out.matched > 0 {
            let c = state.dbs.get(&db).and_then(|m| m.get(&coll));
            if let Some(c) = c {
                let _ = append_journal_for_changed(&jpath, c, &before_keys);
            }
        }
        state.version += 1;
        drop(state);
        let ns = format!("{}.{}", db, coll);
        if out.upserted_id.is_some() {
            for (id, doc) in changed {
                self.oplog_append("i", &ns, Some(doc), Some(id));
            }
        } else {
            for (id, doc) in changed {
                self.oplog_append("u", &ns, Some(doc), Some(id));
            }
        }
        Ok(out)
    }

    pub fn delete(
        &self,
        txn: Option<i64>,
        db: &str,
        coll: &str,
        filter: &Document,
        limit: Option<i64>,
    ) -> Result<i64, StorageError> {
        let db = canon_name(db);
        let coll = canon_name(coll);
        let limit_one = limit == Some(1);

        if let Some(tid) = txn {
            let mut guard = self.txns.lock().unwrap();
            let t = guard.get_mut(&tid).ok_or_else(StorageError::no_transaction)?;
            let Some(c) = t.snapshot.dbs.get_mut(&db).and_then(|m| m.get_mut(&coll)) else {
                return Ok(0);
            };
            let ids: Vec<Bson> = c
                .iter_docs()
                .filter(|d| matches_filter(d, filter))
                .filter_map(|d| d.get("_id").cloned())
                .take(if limit_one { 1 } else { usize::MAX })
                .collect();
            let mut n = 0;
            for id in ids {
                if let Some((_, removed)) = c.remove_id(&id) {
                    n += 1;
                    t.oplog.push(doc! { "op": "d", "ns": format!("{}.{}", db, coll), "o": removed });
                }
            }
            return Ok(n as i64);
        }

        let mut state = self.inner.write().unwrap();
        let (n, need_compact, removed_docs) = {
            let Some(c) = state.dbs.get_mut(&db).and_then(|m| m.get_mut(&coll)) else {
                return Ok(0);
            };
            let jpath = journal_path(&self.data_dir, &db, &coll);
            let ids: Vec<Bson> = c
                .iter_docs()
                .filter(|d| matches_filter(d, filter))
                .filter_map(|d| d.get("_id").cloned())
                .take(if limit_one { 1 } else { usize::MAX })
                .collect();
            let mut n = 0i64;
            let mut removed_docs: Vec<Document> = Vec::new();
            for id in ids {
                if let Some((_, removed)) = c.remove_id(&id) {
                    n += 1;
                    let _ = append_record(&jpath, REC_DELETE, &doc! { "_id": removed.get("_id").cloned().unwrap_or(Bson::Null) });
                    removed_docs.push(removed);
                }
            }
            if n > 0 {
                compact_if_needed(&jpath, c);
            }
            (n, n > 0, removed_docs)
        };
        if need_compact {
            state.version += 1;
        }
        drop(state);
        let ns = format!("{}.{}", db, coll);
        for d in removed_docs {
            self.oplog_append("d", &ns, Some(d), None);
        }
        Ok(n)
    }

    // ---------- indexes ----------

    pub fn create_index(&self, txn: Option<i64>, db: &str, coll: &str, spec: IndexSpec) -> Result<(), StorageError> {
        let dbn = canon_name(db);
        let colln = canon_name(coll);
        if let Some(tid) = txn {
            let mut guard = self.txns.lock().unwrap();
            let t = guard.get_mut(&tid).ok_or_else(StorageError::no_transaction)?;
            let c = get_or_create(&mut t.snapshot, &dbn, &colln);
            return c.add_index_spec(spec);
        }
        let mut state = self.inner.write().unwrap();
        let c = get_or_create(&mut state, &dbn, &colln);
        c.add_index_spec(spec)?;
        let data = c.clone();
        drop(state);
        write_index_file(&index_path(&self.data_dir, &dbn, &colln), &data)
            .map_err(|e| StorageError::new(1, e.to_string()))?;
        Ok(())
    }

    pub fn drop_index(&self, db: &str, coll: &str, name: &str) -> Result<bool, StorageError> {
        if name == "_id_" {
            return Err(StorageError::new(72, "cannot drop _id index"));
        }
        let dbn = canon_name(db);
        let colln = canon_name(coll);
        let mut state = self.inner.write().unwrap();
        let Some(c) = state.dbs.get_mut(&dbn).and_then(|m| m.get_mut(&colln)) else {
            return Ok(false);
        };
        let removed = if name == "*" {
            let names: Vec<String> = c.indexes.iter().map(|s| s.name.clone()).collect();
            for n in names {
                c.remove_index_spec(&n);
            }
            true
        } else {
            c.remove_index_spec(name)
        };
        let data = c.clone();
        drop(state);
        if removed {
            write_index_file(&index_path(&self.data_dir, &dbn, &colln), &data)
                .map_err(|e| StorageError::new(1, e.to_string()))?;
        }
        Ok(removed)
    }

    pub fn list_indexes(&self, db: &str, coll: &str) -> Vec<Document> {
        let dbn = canon_name(db);
        let colln = canon_name(coll);
        let state = self.inner.read().unwrap();
        let mut out = vec![doc! { "v": 2i32, "key": { "_id": 1i32 }, "name": "_id_" }];
        if let Some(c) = state.dbs.get(&dbn).and_then(|m| m.get(&colln)) {
            for spec in &c.indexes {
                if spec.name != "_id_" {
                    out.push(spec.to_doc());
                }
            }
        }
        out
    }

    /// Update expireAfterSeconds on an existing index (collMod support).
    pub fn set_index_ttl(&self, db: &str, coll: &str, name: &str, ttl: Option<i64>) -> Result<bool, StorageError> {
        let dbn = canon_name(db);
        let colln = canon_name(coll);
        let mut state = self.inner.write().unwrap();
        let Some(c) = state.dbs.get_mut(&dbn).and_then(|m| m.get_mut(&colln)) else {
            return Ok(false);
        };
        let mut found = false;
        for spec in c.indexes.iter_mut() {
            if spec.name == name {
                spec.expire_after_seconds = ttl;
                found = true;
                break;
            }
        }
        if !found {
            return Ok(false);
        }
        c.dirty = true;
        let data = c.clone();
        drop(state);
        write_index_file(&index_path(&self.data_dir, &dbn, &colln), &data)
            .map_err(|e| StorageError::new(1, e.to_string()))?;
        Ok(true)
    }

    /// Rename a collection, possibly across databases. Namespaces are "db.collection".
    pub fn rename_collection_ns(&self, from_ns: &str, to_ns: &str, drop_target: bool) -> Result<bool, StorageError> {
        let (fdb_raw, fcoll_raw) = match from_ns.split_once('.') {
            Some(v) => v,
            None => return Err(StorageError::new(2, "invalid source namespace")),
        };
        let (tdb_raw, tcoll_raw) = match to_ns.split_once('.') {
            Some(v) => v,
            None => return Err(StorageError::new(2, "invalid target namespace")),
        };
        let fdb = canon_name(fdb_raw);
        let fcoll = canon_name(fcoll_raw);
        let tdb = canon_name(tdb_raw);
        let tcoll = canon_name(tcoll_raw);
        if fdb == tdb {
            return self.rename_collection(&fdb, &fcoll, &tcoll, drop_target);
        }
        let mut state = self.inner.write().unwrap();
        let Some(data) = state.dbs.get(&fdb).and_then(|m| m.get(&fcoll)).cloned() else {
            return Ok(false);
        };
        let target_exists = state.dbs.get(&tdb).and_then(|m| m.get(&tcoll)).is_some();
        if target_exists {
            if drop_target {
                state.dbs.get_mut(&tdb).unwrap().remove(&tcoll);
            } else {
                return Err(StorageError::new(48, "target namespace exists"));
            }
        }
        if let Some(cols) = state.dbs.get_mut(&fdb) {
            cols.remove(&fcoll);
        }
        let mut moved = data;
        moved.dirty = true;
        state.dbs.entry(tdb.clone()).or_default().insert(tcoll.clone(), moved.clone());
        state.version += 1;
        drop(state);
        let _ = fs::remove_file(journal_path(&self.data_dir, &fdb, &fcoll));
        let _ = fs::remove_file(index_path(&self.data_dir, &fdb, &fcoll));
        write_full_journal(&journal_path(&self.data_dir, &tdb, &tcoll), &moved)
            .map_err(|e| StorageError::new(1, e.to_string()))?;
        write_index_file(&index_path(&self.data_dir, &tdb, &tcoll), &moved)
            .map_err(|e| StorageError::new(1, e.to_string()))?;
        Ok(true)
    }

    /// Describe the plan chosen for a find (for the explain command).
    pub fn plan_summary(&self, db: &str, coll: &str, filter: &Document, sort: Option<&Document>) -> (String, Option<String>) {
        let dbn = canon_name(db);
        let colln = canon_name(coll);
        let state = self.inner.read().unwrap();
        let Some(c) = state.dbs.get(&dbn).and_then(|m| m.get(&colln)) else {
            return ("EOF".to_string(), None);
        };
        if let Some(cond) = filter.get("_id") {
            let eq = match cond {
                Bson::Document(ops) if ops.keys().any(|k| k.starts_with('$')) => {
                    ops.get("$eq").is_some() || ops.get("$in").is_some()
                }
                _ => true,
            };
            if eq {
                return ("IDHACK".to_string(), Some("_id_".to_string()));
            }
        }
        match select_plan(c, filter, sort) {
            Plan::Index { name, .. } => ("IXSCAN".to_string(), Some(name)),
            Plan::FullScan => ("COLLSCAN".to_string(), None),
        }
    }

    /// Total number of index entries across all indexes in a collection (excluding _id index).
    pub fn collection_index_count(&self, db: &str, coll: &str) -> usize {
        let dbn = canon_name(db);
        let colln = canon_name(coll);
        let state = self.inner.read().unwrap();
        state.dbs.get(&dbn).and_then(|m| m.get(&colln)).map(|c| c.indexes.len() + 1).unwrap_or(0)
    }

    // ---------- transactions ----------

    pub fn begin_txn(&self) -> i64 {
        let snapshot = {
            let state = self.inner.read().unwrap();
            State {
                dbs: state.dbs.clone(),
                version: state.version,
            }
        };
        let base_version = snapshot.version;
        let id = self.next_txn.fetch_add(1, AtomicOrdering::Relaxed);
        let txn = Txn { snapshot, base_version, oplog: Vec::new() };
        self.txns.lock().unwrap().insert(id, txn);
        id
    }

    pub fn txn_exists(&self, id: i64) -> bool {
        self.txns.lock().unwrap().contains_key(&id)
    }

    pub fn abort_txn(&self, id: i64) -> bool {
        self.txns.lock().unwrap().remove(&id).is_some()
    }

    pub fn commit_txn(&self, id: i64) -> Result<(), StorageError> {
        let txn = {
            let mut guard = self.txns.lock().unwrap();
            match guard.remove(&id) {
                Some(t) => t,
                None => return Err(StorageError::no_transaction()),
            }
        };
        let mut state = self.inner.write().unwrap();
        if txn.base_version != state.version {
            return Err(StorageError::write_conflict());
        }
        let new_version = state.version + 1;
        let mut snapshot = txn.snapshot;
        snapshot.version = new_version;
        // collect dirty collections to persist fully
        let mut to_persist: Vec<(String, String, CollectionData)> = Vec::new();
        for (db, cols) in &snapshot.dbs {
            for (coll, data) in cols {
                if data.dirty {
                    to_persist.push((db.clone(), coll.clone(), data.clone()));
                }
            }
        }
        *state = snapshot;
        let mut all_keys: Vec<(String, String)> = Vec::new();
        for (db, cols) in &state.dbs {
            for coll in cols.keys() {
                all_keys.push((db.clone(), coll.clone()));
            }
        }
        for (db, coll) in all_keys {
            if let Some(c) = state.dbs.get_mut(&db).and_then(|m| m.get_mut(&coll)) {
                c.dirty = false;
            }
        }
        drop(state);
        for (db, coll, data) in to_persist {
            let p = journal_path(&self.data_dir, &db, &coll);
            let _ = write_full_journal(&p, &data);
            let _ = write_index_file(&index_path(&self.data_dir, &db, &coll), &data);
        }
        for entry in txn.oplog {
            self.push_oplog_doc(entry);
        }
        Ok(())
    }

    // ---------- oplog ----------

    pub fn oplog_append(&self, op: &str, ns: &str, doc: Option<Document>, id: Option<Bson>) {
        let seq = self.oplog_seq.fetch_add(1, AtomicOrdering::Relaxed);
        let mut entry = doc! {
            "ts": Bson::Timestamp(bson::Timestamp { time: now_secs() as u32, increment: seq as u32 }),
            "t": 1i64,
            "op": op,
            "ns": ns,
        };
        if let Some(d) = doc {
            entry.insert("o", Bson::Document(d));
        }
        if let Some(id) = id {
            entry.insert("o2", Bson::Document(doc! { "_id": id }));
        }
        self.push_oplog_doc(entry);
    }

    fn push_oplog_doc(&self, entry: Document) {
        let mut q = self.oplog.lock().unwrap();
        q.push_back(entry);
        while q.len() > 10_000 {
            q.pop_front();
        }
    }

    pub fn oplog_find(&self, limit: Option<i64>) -> Vec<Document> {
        let q = self.oplog.lock().unwrap();
        let n = limit.unwrap_or(i64::MAX).max(0) as usize;
        let skip = q.len().saturating_sub(n);
        q.iter().skip(skip).cloned().collect()
    }

    pub fn oplog_tail(&self) -> Option<Document> {
        self.oplog.lock().unwrap().back().cloned()
    }

    // ---------- admin metadata / auth helpers ----------

    pub fn users_exist(&self) -> bool {
        let state = self.inner.read().unwrap();
        state
            .dbs
            .get("admin")
            .and_then(|m| m.get("system.users"))
            .map(|c| c.len() > 0)
            .unwrap_or(false)
    }

    pub fn user_doc(&self, db: &str, username: &str) -> Option<Document> {
        self.find(None, "admin", "system.users", &doc! { "user": username, "db": db }, None, None, Some(1), None)
            .ok()
            .and_then(|v| v.into_iter().next())
    }

    pub fn role_doc(&self, db: &str, role: &str) -> Option<Document> {
        self.find(None, "admin", "system.roles", &doc! { "role": role, "db": db }, None, None, Some(1), None)
            .ok()
            .and_then(|v| v.into_iter().next())
    }

    // ---------- TTL ----------

    pub fn sweep_ttl(&self) {
        let now_ms = now_millis();
        let mut state = self.inner.write().unwrap();
        let dbs: Vec<String> = state.dbs.keys().cloned().collect();
        for db in dbs {
            let colls: Vec<String> = state.dbs.get(&db).map(|m| m.keys().cloned().collect()).unwrap_or_default();
            for coll in colls {
                let (ttl_specs, ids): (Vec<(String, i64)>, Vec<Bson>) = {
                    let Some(c) = state.dbs.get(&db).and_then(|m| m.get(&coll)) else { continue };
                    let specs: Vec<(String, i64)> = c
                        .indexes
                        .iter()
                        .filter_map(|s| s.expire_after_seconds.map(|e| (s.keys.first().map(|(f, _)| f.clone()).unwrap_or_default(), e)))
                        .collect();
                    if specs.is_empty() {
                        continue;
                    }
                    let mut expired = Vec::new();
                    for d in c.iter_docs() {
                        'outer: for (field, secs) in &specs {
                            if let Some(Bson::DateTime(dt)) = get_path_value(d, field) {
                                if dt.timestamp_millis() <= now_ms - secs * 1000 {
                                    if let Some(id) = d.get("_id") {
                                        expired.push(id.clone());
                                        break 'outer;
                                    }
                                }
                            }
                        }
                    }
                    (specs, expired)
                };
                let _ = ttl_specs;
                if ids.is_empty() {
                    continue;
                }
                let jpath = journal_path(&self.data_dir, &db, &coll);
                if let Some(c) = state.dbs.get_mut(&db).and_then(|m| m.get_mut(&coll)) {
                    for id in ids {
                        if let Some((_, removed)) = c.remove_id(&id) {
                            let _ = append_record(&jpath, REC_DELETE, &doc! { "_id": removed.get("_id").cloned().unwrap_or(Bson::Null) });
                        }
                    }
                }
                state.version += 1;
            }
        }
    }
}

// ---------- update spec ----------

#[derive(Clone, Debug)]
pub struct UpdateSpec {
    pub doc: Document,
    pub is_pipeline: bool,
}

impl UpdateSpec {
    pub fn from_bson(b: &Bson) -> Result<Self, StorageError> {
        match b {
            Bson::Document(d) => Ok(Self { doc: d.clone(), is_pipeline: false }),
            Bson::Array(arr) => {
                let mut stages = Vec::new();
                for item in arr {
                    let d = item.as_document().ok_or_else(|| StorageError::new(9, "update pipeline stages must be documents"))?;
                    stages.push(Bson::Document(d.clone()));
                }
                Ok(Self { doc: doc! { "__pipeline": stages }, is_pipeline: true })
            }
            _ => Err(StorageError::new(9, "update must be a document or pipeline array")),
        }
    }
}

fn run_update(
    c: &mut CollectionData,
    filter: &Document,
    update: &UpdateSpec,
    multi: bool,
    upsert: bool,
    changed_out: &mut Vec<(Bson, Document)>,
) -> Result<UpdateOutcome, StorageError> {
    let candidates: Vec<(usize, BsonKey)> = c
        .id_map
        .iter()
        .filter_map(|(k, pos)| {
            c.docs.get(*pos).and_then(|slot| slot.as_ref()).and_then(|d| {
                if matches_filter(d, filter) {
                    Some((*pos, k.clone()))
                } else {
                    None
                }
            })
        })
        .collect();

    let mut matched = 0i64;
    let mut modified = 0i64;

    for (pos, id_key) in candidates {
        if matched > 0 && !multi {
            break;
        }
        matched += 1;
        let Some(old_doc) = c.docs.get(pos).and_then(|s| s.clone()) else { continue };
        let new_doc = apply_update_doc(&old_doc, update)?;
        if new_doc != old_doc {
            // _id must not change
            if new_doc.get("_id") != old_doc.get("_id") {
                return Err(StorageError::new(66, "Performing an update on the path '_id' would modify the immutable field '_id'"));
            }
            let doc_id = old_doc.get("_id").cloned().unwrap_or(Bson::Null);
            changed_out.push((doc_id, new_doc.clone()));
            c.replace_at(pos, &id_key, &old_doc, new_doc)?;
            modified += 1;
        }
    }

    let mut upserted_id = None;
    if matched == 0 && upsert {
        let mut new_doc = seed_from_filter(filter);
        // apply $setOnInsert first (only on insert)
        if !update.is_pipeline {
            if let Ok(soi) = update.doc.get_document("$setOnInsert") {
                for (k, v) in soi.iter() {
                    set_path(&mut new_doc, k, v.clone());
                }
            }
        }
        // apply update
        match apply_update_doc(&new_doc, update) {
            Ok(d) => new_doc = d,
            Err(e) => return Err(e),
        }
        let id = c.insert_doc(new_doc)?;
        if let Some(d) = c.iter_docs().find(|d| d.get("_id") == Some(&id)) {
            changed_out.push((id.clone(), d.clone()));
        }
        upserted_id = Some(id);
        matched = 1;
        modified = 0;
    }

    Ok(UpdateOutcome { matched, modified, upserted_id })
}

pub fn apply_update_doc(old: &Document, update: &UpdateSpec) -> Result<Document, StorageError> {
    let mut doc = old.clone();
    if update.is_pipeline {
        let stages = update.doc.get_array("__pipeline").cloned().unwrap_or_default();
        for st in stages {
            let Some(sd) = st.as_document() else { continue };
            if let Some(set_doc) = sd.get_document("$set").ok() {
                for (k, v) in set_doc.iter() {
                    let val = crate::expr::eval(v, &doc);
                    set_path(&mut doc, k, val);
                }
            } else if let Some(set_doc) = sd.get_document("$addFields").ok() {
                for (k, v) in set_doc.iter() {
                    let val = crate::expr::eval(v, &doc);
                    set_path(&mut doc, k, val);
                }
            } else if let Some(unset) = sd.get("$unset") {
                match unset {
                    Bson::String(s) => unset_path(&mut doc, s),
                    Bson::Array(arr) => {
                        for f in arr {
                            if let Some(s) = f.as_str() {
                                unset_path(&mut doc, s);
                            }
                        }
                    }
                    _ => {}
                }
            } else if let Some(rep) = sd.get("$replaceRoot") {
                if let Some(expr) = rep.as_document().and_then(|d| d.get("newRoot")) {
                    if let Bson::Document(nd) = crate::expr::eval(expr, &doc) {
                        let id = doc.get("_id").cloned();
                        doc = nd;
                        if let Some(id) = id {
                            if !doc.contains_key("_id") {
                                doc.insert("_id", id);
                            }
                        }
                    }
                }
            }
        }
        return Ok(doc);
    }

    for (op, operand) in update.doc.iter() {
        match op.as_str() {
            "$set" => {
                if let Bson::Document(fields) = operand {
                    for (k, v) in fields.iter() {
                        set_path(&mut doc, k, v.clone());
                    }
                }
            }
            "$setOnInsert" => {
                // applied only when upserting: in update path it's ignored (handled below in seed)
            }
            "$unset" => {
                if let Bson::Document(fields) = operand {
                    for (k, _) in fields.iter() {
                        if k != "_id" {
                            unset_path(&mut doc, k);
                        }
                    }
                }
            }
            "$inc" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        let delta = crate::expr::eval(v, &doc);
                        let cur = get_path_value(&doc, k).unwrap_or(Bson::Int32(0));
                        let new_val = numeric_add(&cur, &delta);
                        set_path(&mut doc, k, new_val);
                    }
                }
            }
            "$mul" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        let factor = crate::expr::eval(v, &doc);
                        let cur = get_path_value(&doc, k).unwrap_or(Bson::Int32(0));
                        set_path(&mut doc, k, numeric_mul(&cur, &factor));
                    }
                }
            }
            "$min" | "$max" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        let val = crate::expr::eval(v, &doc);
                        let cur = get_path_value(&doc, k);
                        let replace = match cur {
                            None => true,
                            Some(ref c) => {
                                let ord = cmp_bson(Some(&val), Some(c));
                                if op == "$min" { ord == std::cmp::Ordering::Less } else { ord == std::cmp::Ordering::Greater }
                            }
                        };
                        if replace {
                            set_path(&mut doc, k, val);
                        }
                    }
                }
            }
            "$rename" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        if let Some(new_path) = v.as_str() {
                            if let Some(old_val) = get_path_value(&doc, k) {
                                unset_path(&mut doc, k);
                                set_path(&mut doc, new_path, old_val);
                            }
                        }
                    }
                }
            }
            "$currentDate" => {
                if let Bson::Document(fields) = operand {
                    for (k, v) in fields.iter() {
                        let ts = v.as_document().and_then(|d| d.get_str("$type").ok()).unwrap_or("date");
                        if ts == "timestamp" {
                            set_path(&mut doc, k, Bson::Timestamp(bson::Timestamp { time: now_secs() as u32, increment: 1 }));
                        } else {
                            set_path(&mut doc, k, Bson::DateTime(bson::DateTime::now()));
                        }
                    }
                }
            }
            "$push" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        let mut arr = match get_path_value(&doc, k) {
                            Some(Bson::Array(a)) => a,
                            _ => Vec::new(),
                        };
                        if let Some(modifiers) = v.as_document() {
                            if let Some(each) = modifiers.get("$each") {
                                if let Bson::Array(items) = each {
                                    let pos = modifiers.get("$position").and_then(as_i64);
                                    if let Some(p) = pos {
                                        let mut inserted = items.clone();
                                        let at = p.max(0) as usize;
                                        let mut rebuilt = Vec::new();
                                        for (i, old) in arr.iter().enumerate() {
                                            if i == at {
                                                rebuilt.extend(inserted.drain(..));
                                            }
                                            rebuilt.push(old.clone());
                                        }
                                        rebuilt.extend(inserted);
                                        arr = rebuilt;
                                    } else {
                                        arr.extend(items.clone());
                                    }
                                }
                                if let Some(slice) = modifiers.get("$slice").and_then(as_i64) {
                                    if slice == 0 {
                                        arr.clear();
                                    } else if slice > 0 && arr.len() > slice as usize {
                                        arr.truncate(slice as usize);
                                    } else if slice < 0 && arr.len() > (-slice) as usize {
                                        arr = arr.split_off(arr.len() - (-slice) as usize);
                                    }
                                }
                            } else {
                                arr.push(v.clone());
                            }
                        } else {
                            arr.push(v.clone());
                        }
                        set_path(&mut doc, k, Bson::Array(arr));
                    }
                }
            }
            "$addToSet" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        let mut arr = match get_path_value(&doc, k) {
                            Some(Bson::Array(a)) => a,
                            _ => Vec::new(),
                        };
                        if let Some(each) = v.as_document().and_then(|d| d.get("$each")) {
                            if let Bson::Array(items) = each {
                                for item in items {
                                    if !arr.contains(item) {
                                        arr.push(item.clone());
                                    }
                                }
                            }
                        } else if !arr.contains(v) {
                            arr.push(v.clone());
                        }
                        set_path(&mut doc, k, Bson::Array(arr));
                    }
                }
            }
            "$pull" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        if let Some(Bson::Array(arr)) = get_path_value(&doc, k) {
                            let new_arr: Vec<Bson> = arr
                                .into_iter()
                                .filter(|item| {
                                    if let Some(cond_doc) = v.as_document() {
                                        if cond_doc.keys().any(|key| key.starts_with('$')) {
                                            let synthetic = doc! { "__v": item.clone() };
                                            // operators apply to the element value
                                            let filter = doc! { "__v": v.clone() };
                                            matches_filter(&synthetic, &filter)
                                        } else if let Bson::Document(item_doc) = item {
                                            matches_filter(item_doc, cond_doc)
                                        } else {
                                            true
                                        }
                                    } else {
                                        item != v
                                    }
                                })
                                .collect();
                            set_path(&mut doc, k, Bson::Array(new_arr));
                        }
                    }
                }
            }
            "$pop" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        if let Some(Bson::Array(mut arr)) = get_path_value(&doc, k) {
                            if as_i64(v).unwrap_or(1) < 0 {
                                if !arr.is_empty() {
                                    arr.remove(0);
                                }
                            } else {
                                arr.pop();
                            }
                            set_path(&mut doc, k, Bson::Array(arr));
                        }
                    }
                }
            }
            "$bit" => {
                if let Bson::Document(fields) = operand {
                    let fields = fields.clone();
                    for (k, v) in fields.iter() {
                        let Some(ops) = v.as_document() else { continue };
                        let mut cur = get_path_value(&doc, k).and_then(|x| as_i64(&x)).unwrap_or(0);
                        for (bop, bval) in ops.iter() {
                            let n = as_i64(bval).unwrap_or(0);
                            match bop.as_str() {
                                "and" => cur &= n,
                                "or" => cur |= n,
                                "xor" => cur ^= n,
                                _ => {}
                            }
                        }
                        set_path(&mut doc, k, Bson::Int64(cur));
                    }
                }
            }
            _ => {
                // replacement-style update (no operators): replace whole doc keeping _id
                let has_ops = update.doc.keys().any(|k| k.starts_with('$'));
                if !has_ops && !op.starts_with('$') && update.doc.len() > 0 {
                    let id = old.get("_id").cloned();
                    let mut nd = update.doc.clone();
                    if let Some(id) = id {
                        nd.insert("_id", id);
                    }
                    return Ok(nd);
                }
            }
        }
    }
    // handle $setOnInsert on upsert: caller seeds before update; the operator is a no-op here if doc already exists
    Ok(doc)
}

fn numeric_add(a: &Bson, b: &Bson) -> Bson {
    match (a, b) {
        (Bson::Int32(x), Bson::Int32(y)) => Bson::Int32(x.saturating_add(*y)),
        (Bson::Int64(x), Bson::Int64(y)) => Bson::Int64(x.saturating_add(*y)),
        (Bson::Int32(x), Bson::Int64(y)) => Bson::Int64((*x as i64).saturating_add(*y)),
        (Bson::Int64(x), Bson::Int32(y)) => Bson::Int64(x.saturating_add(*y as i64)),
        _ => {
            let x = crate::bsonutil::as_f64(a).unwrap_or(0.0);
            let y = crate::bsonutil::as_f64(b).unwrap_or(0.0);
            Bson::Double(x + y)
        }
    }
}

fn numeric_mul(a: &Bson, b: &Bson) -> Bson {
    match (a, b) {
        (Bson::Int32(x), Bson::Int32(y)) => Bson::Int32(x.saturating_mul(*y)),
        (Bson::Int64(x), Bson::Int64(y)) => Bson::Int64(x.saturating_mul(*y)),
        (Bson::Int32(x), Bson::Int64(y)) => Bson::Int64((*x as i64).saturating_mul(*y)),
        (Bson::Int64(x), Bson::Int32(y)) => Bson::Int64(x.saturating_mul(*y as i64)),
        _ => {
            let x = crate::bsonutil::as_f64(a).unwrap_or(0.0);
            let y = crate::bsonutil::as_f64(b).unwrap_or(0.0);
            Bson::Double(x * y)
        }
    }
}

fn seed_from_filter(filter: &Document) -> Document {
    let mut doc = Document::new();
    for (k, v) in filter.iter() {
        if k.starts_with('$') {
            continue;
        }
        match v {
            Bson::Document(ops) if ops.keys().any(|op| op.starts_with('$')) => {
                if let Some(eq) = ops.get("$eq") {
                    set_path(&mut doc, k, eq.clone());
                }
            }
            other => {
                set_path(&mut doc, k, other.clone());
            }
        }
    }
    doc
}

// ---------- find planner ----------

enum Plan {
    FullScan,
    Index { name: String, ids: Vec<BsonKey>, ordered: bool },
}

fn sort_matches_index(spec: &IndexSpec, sort: Option<&Document>) -> bool {
    let Some(sort) = sort else { return true };
    let sort_keys: Vec<(String, i32)> = sort
        .iter()
        .map(|(k, v)| (k.clone(), if as_i64(v).unwrap_or(1) < 0 { -1 } else { 1 }))
        .collect();
    if sort_keys.len() > spec.keys.len() {
        return false;
    }
    for (i, (f, d)) in sort_keys.iter().enumerate() {
        if spec.keys[i].0 != *f || spec.keys[i].1 != *d {
            return false;
        }
    }
    true
}

fn select_plan(c: &CollectionData, filter: &Document, sort: Option<&Document>) -> Plan {
    for spec in &c.indexes {
        let Some((field, _)) = spec.keys.first() else { continue };
        let Some(cond) = filter.get(field) else { continue };
        let Some(index_map) = c.index_data.get(&spec.name) else { continue };
        let mut ids: Vec<BsonKey> = Vec::new();
        if let Bson::Document(ops) = cond {
            if ops.keys().any(|k| k.starts_with('$')) {
                if let Some(eq) = ops.get("$eq") {
                    if let Some(set) = index_map.get(&IndexKey(vec![BsonKey(eq.clone())])) {
                        ids.extend(set.iter().cloned());
                    }
                } else if let Some(Bson::Array(arr)) = ops.get("$in") {
                    for v in arr.iter().take(256) {
                        if let Some(set) = index_map.get(&IndexKey(vec![BsonKey(v.clone())])) {
                            ids.extend(set.iter().cloned());
                        }
                    }
                } else if ops.contains_key("$gt") || ops.contains_key("$gte") || ops.contains_key("$lt") || ops.contains_key("$lte") {
                    let lower = ops.get("$gt").or_else(|| ops.get("$gte"));
                    let upper = ops.get("$lt").or_else(|| ops.get("$lte"));
                    let start = match lower {
                        Some(v) => IndexKey(vec![BsonKey(v.clone())]),
                        None => IndexKey(vec![BsonKey(Bson::MinKey)]),
                    };
                    let end = match upper {
                        Some(v) => IndexKey(vec![BsonKey(v.clone())]),
                        None => IndexKey(vec![BsonKey(Bson::MaxKey)]),
                    };
                    if start <= end {
                        for (_k, set) in index_map.range(start..=end) {
                            ids.extend(set.iter().cloned());
                        }
                    }
                } else {
                    continue;
                }
            } else {
                if let Some(set) = index_map.get(&IndexKey(vec![BsonKey(cond.clone())])) {
                    ids.extend(set.iter().cloned());
                }
            }
        } else if let Some(set) = index_map.get(&IndexKey(vec![BsonKey(cond.clone())])) {
            ids.extend(set.iter().cloned());
        }
        let ordered = sort_matches_index(spec, sort);
        return Plan::Index { name: spec.name.clone(), ids, ordered };
    }
    Plan::FullScan
}

fn run_find(
    c: Option<&CollectionData>,
    filter: &Document,
    sort: Option<&Document>,
    skip: Option<i64>,
    limit: Option<i64>,
    projection: Option<&Document>,
) -> Vec<Document> {
    let Some(c) = c else { return Vec::new() };
    let mut docs: Vec<Document> = match select_plan(c, filter, sort) {
        Plan::Index { ids, ordered, .. } => {
            let mut out = Vec::new();
            for id in ids {
                if let Some(pos) = c.id_map.get(&id) {
                    if let Some(Some(d)) = c.docs.get(*pos) {
                        if matches_filter(d, filter) {
                            out.push(d.clone());
                        }
                    }
                }
            }
            if !ordered {
                sort_docs(&mut out, sort);
            }
            out
        }
        Plan::FullScan => {
            let mut out: Vec<Document> = c.iter_docs().filter(|d| matches_filter(d, filter)).cloned().collect();
            sort_docs(&mut out, sort);
            out
        }
    };

    let skip_n = skip.unwrap_or(0).max(0) as usize;
    if skip_n > 0 {
        if skip_n >= docs.len() {
            docs.clear();
        } else {
            docs = docs.split_off(skip_n);
        }
    }
    if let Some(limit) = limit {
        let lim = limit.max(0) as usize;
        if docs.len() > lim {
            docs.truncate(lim);
        }
    }
    if let Some(proj) = projection {
        docs = docs.iter().map(|d| crate::expr::project(d, proj)).collect();
    }
    docs
}

fn sort_docs(docs: &mut [Document], sort: Option<&Document>) {
    let Some(sort) = sort else { return };
    let keys: Vec<(String, i32)> = sort
        .iter()
        .map(|(k, v)| (k.clone(), if as_i64(v).unwrap_or(1) < 0 { -1 } else { 1 }))
        .collect();
    if keys.is_empty() {
        return;
    }
    docs.sort_by(|a, b| {
        for (k, dir) in &keys {
            let av = get_path_value(a, k);
            let bv = get_path_value(b, k);
            let ord = cmp_bson(av.as_ref(), bv.as_ref());
            if ord != std::cmp::Ordering::Equal {
                return if *dir < 0 { ord.reverse() } else { ord };
            }
        }
        std::cmp::Ordering::Equal
    });
}

// ---------- persistence helpers ----------

pub fn canon_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        "_".to_string()
    } else {
        out
    }
}

fn journal_path(data_dir: &Path, db: &str, coll: &str) -> PathBuf {
    data_dir.join(canon_name(db)).join(format!("{}.bson", canon_name(coll)))
}

fn index_path(data_dir: &Path, db: &str, coll: &str) -> PathBuf {
    data_dir.join(canon_name(db)).join(format!("{}.idx", canon_name(coll)))
}

fn get_or_create<'a>(state: &'a mut State, db: &str, coll: &str) -> &'a mut CollectionData {
    state.dbs.entry(db.to_string()).or_default().entry(coll.to_string()).or_default()
}

fn bson_bytes(d: &Document) -> Vec<u8> {
    let mut v = Vec::new();
    let _ = d.to_writer(&mut v);
    v
}

fn append_record(path: &Path, op: u8, d: &Document) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    let bytes = bson_bytes(d);
    f.write_all(&[op])?;
    f.write_all(&(bytes.len() as u32).to_le_bytes())?;
    f.write_all(&bytes)?;
    Ok(())
}

fn read_journal(path: &Path) -> io::Result<Vec<(u8, Document)>> {
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 5 <= bytes.len() {
        let op = bytes[pos];
        let len = u32::from_le_bytes(bytes[pos + 1..pos + 5].try_into().unwrap()) as usize;
        pos += 5;
        if len < 5 || pos + len > bytes.len() {
            break;
        }
        if let Ok(d) = Document::from_reader(&mut Cursor::new(&bytes[pos..pos + len])) {
            out.push((op, d));
            pos += len;
        } else {
            break;
        }
    }
    Ok(out)
}

fn write_full_journal(path: &Path, c: &CollectionData) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut buf: Vec<u8> = Vec::new();
    for d in c.iter_docs() {
        let bytes = bson_bytes(d);
        buf.push(REC_INSERT);
        buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        buf.extend_from_slice(&bytes);
    }
    let tmp = path.with_extension("bson.tmp");
    fs::write(&tmp, &buf)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn write_index_file(path: &Path, c: &CollectionData) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let specs: Vec<Bson> = c.indexes.iter().map(|s| Bson::Document(s.to_doc())).collect();
    let d = doc! { "indexes": Bson::Array(specs) };
    let bytes = bson_bytes(&d);
    let tmp = path.with_extension("idx.tmp");
    fs::write(&tmp, &bytes)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn read_index_file(path: &Path) -> Vec<IndexSpec> {
    let Ok(bytes) = fs::read(path) else { return Vec::new() };
    let Ok(d) = Document::from_reader(&mut Cursor::new(&bytes[..])) else { return Vec::new() };
    let Ok(arr) = d.get_array("indexes") else { return Vec::new() };
    arr.iter().filter_map(|b| b.as_document().and_then(IndexSpec::from_doc)).collect()
}

fn compact_if_needed(path: &Path, c: &CollectionData) {
    let tombstones = c.docs.len().saturating_sub(c.id_map.len());
    if tombstones > 1024 && tombstones * 2 > c.docs.len() {
        let _ = write_full_journal(path, c);
    }
}

fn append_journal_for_changed(path: &Path, c: &CollectionData, before_ids: &BTreeSet<BsonKey>) -> io::Result<()> {
    // Since we don't track the exact previous state per doc for updated docs, we rewrite the journal.
    // This keeps the on-disk state always consistent after updates.
    let _ = before_ids;
    write_full_journal(path, c)
}

fn load_state(data_dir: &Path) -> io::Result<State> {
    let mut state = State::default();
    if !data_dir.exists() {
        return Ok(state);
    }
    for db_entry in fs::read_dir(data_dir)? {
        let db_entry = db_entry?;
        let db_path = db_entry.path();
        if !db_path.is_dir() {
            continue;
        }
        let db_name = db_entry.file_name().to_string_lossy().to_string();
        let mut collections: BTreeMap<String, CollectionData> = BTreeMap::new();
        for entry in fs::read_dir(&db_path)? {
            let entry = entry?;
            let p = entry.path();
            if p.extension().and_then(|s| s.to_str()) != Some("bson") {
                continue;
            }
            let coll_name = match p.file_stem().and_then(|s| s.to_str()) {
                Some(s) => s.to_string(),
                None => continue,
            };
            let mut c = CollectionData::default();
            // load indexes first
            let idx_p = index_path(data_dir, &db_name, &coll_name);
            c.indexes = read_index_file(&idx_p);
            for (op, d) in read_journal(&p)? {
                match op {
                    REC_INSERT | REC_UPDATE => {
                        let mut doc = d;
                        let id = match doc.get("_id") {
                            Some(id) => id.clone(),
                            None => {
                                doc.insert("_id", Bson::ObjectId(bson::oid::ObjectId::new()));
                                doc.get("_id").cloned().unwrap_or(Bson::Null)
                            }
                        };
                        let id_key = BsonKey(id.clone());
                        if let Some(pos) = c.id_map.get(&id_key).copied() {
                            c.docs[pos] = Some(doc);
                        } else {
                            let pos = c.docs.len();
                            c.docs.push(Some(doc));
                            c.id_map.insert(id_key, pos);
                        }
                    }
                    REC_DELETE => {
                        if let Some(id) = d.get("_id") {
                            let id_key = BsonKey(id.clone());
                            if let Some(pos) = c.id_map.remove(&id_key) {
                                c.docs[pos] = None;
                            }
                        }
                    }
                    _ => {}
                }
            }
            c.rebuild_indexes();
            c.dirty = false;
            collections.insert(coll_name, c);
        }
        if !collections.is_empty() {
            state.dbs.insert(db_name, collections);
        }
    }
    Ok(state)
}

fn now_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

fn now_millis() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}
