//! Command dispatch, connection/session state, authorization, indexes,
//! transactions, and MongoDB wire-protocol command handlers.

use crate::aggregate;
use crate::auth::{self, AuthCtx, ConnState};
use crate::bsonutil::{as_i64, matches_filter};
use crate::storage::{IndexSpec, Storage, StorageError, UpdateSpec};
use crate::wire::{encode_op_msg, encode_op_reply, ClientMessage, OpMsg, OpQuery};
use bson::{doc, Bson, Document};
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};
use std::sync::{Mutex, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------
// Cursors
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct CursorState {
    docs: Vec<Document>,
    pos: usize,
    ns: String,
}

static CURSORS: OnceLock<Mutex<HashMap<i64, CursorState>>> = OnceLock::new();
static NEXT_CURSOR_ID: AtomicI64 = AtomicI64::new(1);

fn cursor_store() -> &'static Mutex<HashMap<i64, CursorState>> {
    CURSORS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn store_cursor(ns: String, docs: Vec<Document>, pos: usize) -> i64 {
    if pos >= docs.len() {
        return 0;
    }
    let id = NEXT_CURSOR_ID.fetch_add(1, AtomicOrdering::Relaxed);
    let mut guard = cursor_store().lock().unwrap();
    guard.insert(id, CursorState { docs, pos, ns });
    id
}

fn take_cursor_batch(id: i64, batch_size: usize) -> (Vec<Document>, i64, String) {
    let mut guard = cursor_store().lock().unwrap();
    let Some(state) = guard.get_mut(&id) else {
        return (Vec::new(), 0, String::new());
    };
    let end = (state.pos + batch_size).min(state.docs.len());
    let batch = state.docs[state.pos..end].to_vec();
    state.pos = end;
    let ns = state.ns.clone();
    if state.pos >= state.docs.len() {
        guard.remove(&id);
        (batch, 0, ns)
    } else {
        (batch, id, ns)
    }
}

fn make_cursor_reply(ns: &str, docs: Vec<Document>, mut batch_size: usize, single_batch: bool) -> Document {
    let total = docs.len();
    let (first, cursor_id, keep) = if single_batch {
        if batch_size == 0 {
            batch_size = total;
        }
        let take = batch_size.min(total);
        (docs[..take].to_vec(), 0i64, None)
    } else if total > batch_size {
        let first = docs[..batch_size].to_vec();
        (first, -1i64, Some(docs))
    } else {
        (docs, 0i64, None)
    };
    let cursor_id = if cursor_id == -1 {
        let id = NEXT_CURSOR_ID.fetch_add(1, AtomicOrdering::Relaxed);
        if let Some(all) = keep {
            cursor_store().lock().unwrap().insert(id, CursorState { docs: all, pos: batch_size, ns: ns.to_string() });
        }
        id
    } else {
        0
    };
    let arr: Vec<Bson> = first.into_iter().map(Bson::Document).collect();
    doc! {
        "cursor": {
            "id": cursor_id,
            "ns": ns,
            "firstBatch": Bson::Array(arr)
        },
        "ok": 1.0
    }
}

// ---------------------------------------------------------------------------
// Transactions keyed by logical session id
// ---------------------------------------------------------------------------

struct TxnSession {
    txn_id: i64,
    txn_number: i64,
}

static TXN_SESSIONS: OnceLock<Mutex<HashMap<String, TxnSession>>> = OnceLock::new();

fn txn_sessions() -> &'static Mutex<HashMap<String, TxnSession>> {
    TXN_SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn lsid_key(cmd: &Document) -> Option<String> {
    let lsid = cmd.get_document("lsid").ok()?;
    let id = lsid.get("id")?;
    Some(format!("{:?}", id))
}

fn resolve_txn(cmd: &Document, storage: &Storage) -> Option<i64> {
    let key = lsid_key(cmd)?;
    let start = cmd.get_bool("startTransaction").unwrap_or(false);
    let autocommit = cmd.get_bool("autocommit").ok();
    let txn_number = cmd.get("txnNumber").and_then(as_i64).unwrap_or(0);
    if start {
        let mut map = txn_sessions().lock().unwrap();
        if let Some(old) = map.remove(&key) {
            storage.abort_txn(old.txn_id);
        }
        let txn_id = storage.begin_txn();
        map.insert(key, TxnSession { txn_id, txn_number });
        return Some(txn_id);
    }
    if autocommit == Some(false) {
        let map = txn_sessions().lock().unwrap();
        if let Some(s) = map.get(&key) {
            if txn_number == 0 || s.txn_number == txn_number {
                return Some(s.txn_id);
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Entry points
// ---------------------------------------------------------------------------

pub fn handle_message(
    msg: &ClientMessage,
    storage: &Storage,
    request_id_counter: i32,
    conn: &mut ConnState,
) -> io::Result<Vec<u8>> {
    match msg {
        ClientMessage::Msg(m) => handle_op_msg(m, storage, request_id_counter, conn),
        ClientMessage::Query(q) => handle_op_query(q, storage, request_id_counter, conn),
        ClientMessage::Unknown { header } => {
            let reply = doc! {
                "ok": 0.0,
                "errmsg": format!("unsupported opcode: {}", header.op_code),
                "code": 1,
            };
            encode_op_msg(request_id_counter, header.request_id, &reply)
        }
    }
}

fn handle_op_query(q: &OpQuery, storage: &Storage, request_id: i32, conn: &mut ConnState) -> io::Result<Vec<u8>> {
    let mut cmd = q.query.clone();
    let db = q.full_collection_name.split('.').next().unwrap_or("admin").to_string();
    // Legacy OP_QUERY wraps the command inside $query (with $readPreference etc.)
    if let Ok(inner) = cmd.get_document("$query") {
        let mut merged = inner.clone();
        if !merged.contains_key("$db") {
            merged.insert("$db", db.clone());
        }
        cmd = merged;
    }
    let cmd_name = first_key(&cmd).unwrap_or("").to_lowercase();
    let reply = match cmd_name.as_str() {
        "ismaster" | "hello" => hello_doc(&cmd, storage),
        "buildinfo" => build_info_doc(),
        _ => dispatch_command(&cmd, &db, storage, conn),
    };
    encode_op_reply(request_id, q.header.request_id, &reply)
}

fn handle_op_msg(m: &OpMsg, storage: &Storage, request_id: i32, conn: &mut ConnState) -> io::Result<Vec<u8>> {
    let mut cmd = m.body.clone();
    for (name, docs) in &m.document_sequences {
        let arr: Vec<Bson> = docs.iter().cloned().map(Bson::Document).collect();
        cmd.insert(name.clone(), Bson::Array(arr));
    }
    let db = cmd.get_str("$db").unwrap_or("admin").to_string();
    let reply = dispatch_command(&cmd, &db, storage, conn);
    let _ = m.flags;
    encode_op_msg(request_id, m.header.request_id, &reply)
}

fn first_key(doc: &Document) -> Option<&str> {
    doc.keys().next().map(|s| s.as_str())
}

fn dispatch_command(cmd: &Document, db: &str, storage: &Storage, conn: &mut ConnState) -> Document {
    let name = first_key(cmd).unwrap_or("").to_string();
    let lower = name.to_lowercase();
    if std::env::var_os("MONGORUST_DEBUG").is_some() {
        eprintln!("[cmd] db={} {}", db, name);
    }

    // Commands that are always allowed (handshake / authentication / session plumbing).
    let pre_auth = matches!(
        lower.as_str(),
        "hello"
            | "ismaster"
            | "ping"
            | "buildinfo"
            | "saslstart"
            | "saslcontinue"
            | "saslsupportedmechs"
            | "getnonce"
            | "logout"
            | "endsessions"
            | "refreshsessions"
            | "killsessions"
            | "killallsessions"
            | "killallsessionsbypattern"
            | "connectionstatus"
            | "whatsmyuri"
            | "getfreemonitoringstatus"
            | "hostinfo"
    );

    let users_exist = storage.users_exist();
    if users_exist && conn.auth.is_none() && !pre_auth {
        return unauthorized_doc(&name);
    }

    // Authorization (only meaningful when auth is enabled and a user is authenticated).
    if users_exist {
        if let Some(ctx) = conn.auth.clone() {
            if !pre_auth {
                if let Err(err) = authorize(cmd, &lower, db, storage, &ctx) {
                    return err;
                }
            }
        }
    }

    // Transaction lifecycle commands.
    if lower == "committransaction" {
        return commit_transaction(cmd, storage);
    }
    if lower == "aborttransaction" {
        return abort_transaction(cmd, storage);
    }

    let txn = resolve_txn(cmd, storage);

    match lower.as_str() {
        "hello" | "ismaster" => hello_doc(cmd, storage),
        "ping" => ok_doc(),
        "buildinfo" => build_info_doc(),
        "getparameter" => get_parameter(cmd),
        "listdatabases" => list_databases(cmd, storage, conn),
        "listcollections" => list_collections(cmd, db, storage, conn),
        "create" => create_collection(cmd, db, storage),
        "drop" => drop_collection(cmd, db, storage),
        "dropdatabase" => drop_database(cmd, db, storage),
        "insert" => insert(cmd, db, storage, txn),
        "find" => find(cmd, db, storage, txn),
        "update" => update(cmd, db, storage, txn),
        "delete" => delete(cmd, db, storage, txn),
        "count" => count(cmd, db, storage, txn),
        "distinct" => distinct(cmd, db, storage, txn),
        "aggregate" => aggregate_cmd(cmd, db, storage, txn),
        "getmore" => get_more(cmd),
        "killcursors" => kill_cursors(cmd),
        "findandmodify" | "findoneandupdate" | "findoneanddelete" | "findoneandreplace" => {
            find_and_modify(cmd, db, storage, &name, txn)
        }
        "createindexes" => create_indexes(cmd, db, storage, txn),
        "listindexes" => list_indexes(cmd, db, storage),
        "dropindexes" => drop_indexes(cmd, db, storage),
        "renamecollection" => rename_collection(cmd, db, storage),
        "collmod" => coll_mod(cmd, db, storage),
        "explain" => explain(cmd, db, storage, txn),
        "saslsupportedmechs" => sasl_supported_mechs(cmd, db, storage),
        "connectionstatus" => connection_status(conn),
        "whatsmyuri" => doc! { "you": "127.0.0.1:0", "ok": 1.0 },
        "hostinfo" => host_info(),
        "endsessions" | "refreshsessions" | "killsessions" | "killallsessions" | "killallsessionsbypattern" => ok_doc(),
        "getcmdlineopts" => doc! { "argv": ["mongorust"], "parsed": Bson::Document(Document::new()), "ok": 1.0 },
        "getlog" => doc! { "totalLinesWritten": 0i64, "log": Bson::Array(vec![]), "ok": 1.0 },
        "serverstatus" => server_status(storage),
        "dbstats" => db_stats(cmd, db, storage),
        "collstats" => coll_stats(cmd, db, storage),
        "getfreemonitoringstatus" => doc! { "state": "undecided", "ok": 1.0 },
        "setfreemonitoringstatus" => ok_doc(),
        "replsetgetstatus" => repl_set_get_status(storage),
        "replsetgetconfig" => repl_set_get_config(),
        "atlasversion" => err_code_name(26, "NamespaceNotFound", "not atlas"),
        "startsession" => start_session(),
        "getnonce" => doc! { "nonce": "mongorustnonce", "ok": 1.0 },
        "logout" => {
            conn.auth = None;
            doc! { "ok": 1.0 }
        }
        "createuser" => create_user(cmd, db, storage),
        "dropuser" => drop_user(cmd, db, storage),
        "updateuser" => update_user(cmd, db, storage),
        "usersinfo" => users_info(cmd, db, storage, conn),
        "createrole" => create_role(cmd, db, storage),
        "droprole" => drop_role(cmd, db, storage),
        "updaterole" => update_role(cmd, db, storage),
        "rolesinfo" => roles_info(cmd, db, storage),
        "grantrolestouser" => grant_roles_to_user(cmd, db, storage, true),
        "revokerolesfromuser" => grant_roles_to_user(cmd, db, storage, false),
        "grantprivilegestorole" => grant_privileges_to_role(cmd, db, storage, true),
        "revokeprivilegesfromrole" => grant_privileges_to_role(cmd, db, storage, false),
        "saslstart" => sasl_start(cmd, db, storage),
        "saslcontinue" => sasl_continue(cmd, storage, conn),
        "authenticate" => err_code_name(18, "AuthenticationFailed", "Use SCRAM-SHA-256 (saslStart/saslContinue)"),
        "setfeaturecompatibilityversion" => {
            storage.set_fcv(cmd.get_str("setFeatureCompatibilityVersion").unwrap_or("7.0"));
            ok_doc()
        }
        "validate" => validate(cmd, db, storage),
        "reindex" => ok_doc(),
        "compact" => ok_doc(),
        "profile" => doc! { "was": 0i32, "ok": 1.0 },
        "setprofilinglevel" => doc! { "was": 0i32, "ok": 1.0 },
        "fsync" => doc! { "numFiles": 0i32, "ok": 1.0 },
        "currentop" => doc! { "inprog": Bson::Array(vec![]), "ok": 1.0 },
        "getdefaultrwconcern" => doc! {
            "defaultReadConcern": { "level": "local", "provenance": "default" },
            "defaultWriteConcern": { "w": "majority", "provenance": "default" },
            "ok": 1.0
        },
        "getlastError" | "getlasterror" => doc! { "n": 0i32, "connectionId": 1i32, "err": Bson::Null, "ok": 1.0 },
        "admincommand" | "_isself" => ok_doc(),
        "isdbgrid" => err_code_name(59, "CommandNotFound", "no such command: 'isdbgrid'"),
        _ => {
            if lower.starts_with("get") || lower.ends_with("status") {
                doc! { "ok": 1.0 }
            } else {
                err_code_name(59, "CommandNotFound", &format!("no such command: '{name}'"))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Reply helpers
// ---------------------------------------------------------------------------

fn ok_doc() -> Document {
    doc! { "ok": 1.0 }
}

fn err_doc(code: i32, msg: &str) -> Document {
    doc! { "ok": 0.0, "errmsg": msg, "code": code }
}

fn err_code_name(code: i32, code_name: &str, msg: &str) -> Document {
    doc! { "ok": 0.0, "errmsg": msg, "code": code, "codeName": code_name }
}

fn unauthorized_doc(cmd: &str) -> Document {
    err_code_name(13, "Unauthorized", &format!("command {cmd} requires authentication"))
}

fn storage_err(e: StorageError) -> Document {
    let code_name = match e.code {
        11000 => "DuplicateKey",
        112 => "WriteConflict",
        251 => "NoSuchTransaction",
        26 => "NamespaceNotFound",
        27 => "IndexNotFound",
        48 => "NamespaceExists",
        66 => "ImmutableField",
        72 => "InvalidOptions",
        40065 => "Location40065",
        40066 => "Location40066",
        40324 => "Location40324",
        40414 => "Location40414",
        _ => "Location",
    };
    err_code_name(e.code, code_name, &e.message)
}

fn to_i64(v: Option<&Bson>, default: i64) -> i64 {
    v.and_then(as_i64).unwrap_or(default)
}

// ---------------------------------------------------------------------------
// Handshake / informational
// ---------------------------------------------------------------------------

fn hello_doc(cmd: &Document, storage: &Storage) -> Document {
    let mut d = doc! {
        "ismaster": true,
        "helloOk": true,
        "isWritablePrimary": true,
        "secondary": false,
        "standalone": true,
        "maxBsonObjectSize": 16_777_216i32,
        "maxMessageSizeBytes": 48_000_000i32,
        "maxWriteBatchSize": 100_000i32,
        "localTime": Bson::DateTime(bson::DateTime::now()),
        "logicalSessionTimeoutMinutes": 30i32,
        "connectionId": 1i32,
        "minWireVersion": 0i32,
        "maxWireVersion": 21i32,
        "readOnly": false,
        "compression": Bson::Array(vec![]),
        "ok": 1.0
    };
    if let Ok(target) = cmd.get_str("saslSupportedMechs") {
        let (udb, user) = match target.split_once('.') {
            Some((u, p)) => (u, p),
            None => (cmd.get_str("$db").unwrap_or("admin"), target),
        };
        let mechs: Vec<Bson> = if storage.user_doc(udb, user).is_some() {
            vec![Bson::String("SCRAM-SHA-256".to_string())]
        } else {
            vec![]
        };
        d.insert("saslSupportedMechs", Bson::Array(mechs));
    }
    d
}

fn build_info_doc() -> Document {
    doc! {
        "version": "7.0.0-mongorust",
        "gitVersion": env!("CARGO_PKG_VERSION"),
        "versionArray": [7i32, 0i32, 0i32, 0i32],
        "bits": 64i32,
        "debug": false,
        "maxBsonObjectSize": 16_777_216i32,
        "storageEngines": ["mongorust"],
        "javascriptEngine": "none",
        "ok": 1.0
    }
}

fn get_parameter(cmd: &Document) -> Document {
    let mut reply = Document::new();
    let all = cmd.get("*").and_then(as_i64).unwrap_or(0) == 1
        || cmd.get("allParameters").and_then(as_i64).unwrap_or(0) == 1;
    if all || cmd.contains_key("featureCompatibilityVersion") {
        reply.insert("featureCompatibilityVersion", doc! { "version": "7.0" });
    }
    if all || cmd.contains_key("authenticationMechanisms") {
        reply.insert("authenticationMechanisms", Bson::Array(vec![Bson::String("SCRAM-SHA-256".to_string())]));
    }
    if all || cmd.contains_key("quiet") {
        reply.insert("quiet", false);
    }
    if all || cmd.contains_key("maxTransactionLockRequestTimeoutMillis") {
        reply.insert("maxTransactionLockRequestTimeoutMillis", 5i32);
    }
    reply.insert("ok", 1.0);
    reply
}

fn host_info() -> Document {
    let os = std::env::consts::OS;
    let arch = std::env::consts::ARCH;
    doc! {
        "system": {
            "currentTime": Bson::DateTime(bson::DateTime::now()),
            "hostname": "mongorust",
            "cpuAddrSize": 64i32,
            "memSizeMB": 0i32,
            "numCores": 0i32,
        },
        "os": { "type": os, "name": os, "version": "unknown" },
        "extra": { "versionString": format!("mongorust {} on {}/{}", env!("CARGO_PKG_VERSION"), os, arch) },
        "ok": 1.0
    }
}

fn server_status(storage: &Storage) -> Document {
    let uptime = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let dbs = storage.list_databases();
    let mut objects = 0i64;
    for db in &dbs {
        for c in storage.list_collections(db) {
            objects += storage.count(None, db, &c, &Document::new()).unwrap_or(0);
        }
    }
    doc! {
        "host": "mongorust",
        "version": "7.0.0-mongorust",
        "process": "mongorust",
        "pid": std::process::id() as i64,
        "uptime": uptime,
        "uptimeMillis": uptime * 1000,
        "localTime": Bson::DateTime(bson::DateTime::now()),
        "connections": { "current": 1i32, "available": 999999i32, "totalCreated": 1i32 },
        "opcounters": {
            "insert": 0i64, "query": 0i64, "update": 0i64, "delete": 0i64,
            "getmore": 0i64, "command": 0i64
        },
        "storageEngine": { "name": "mongorust", "supportsCommittedReads": true, "readOnly": false, "persistent": true },
        "catalogStats": {
            "collections": 0i32, "views": 0i32, "databases": dbs.len() as i32,
            "objects": objects
        },
        "ok": 1.0
    }
}

fn repl_set_get_status(_storage: &Storage) -> Document {
    err_code_name(76, "NoReplicationEnabled", "not running with --replSet")
}

fn repl_set_get_config() -> Document {
    err_code_name(76, "NoReplicationEnabled", "not running with --replSet")
}

fn connection_status(conn: &ConnState) -> Document {
    match &conn.auth {
        Some(ctx) => {
            let roles: Vec<Bson> = ctx
                .roles
                .iter()
                .map(|(r, d)| Bson::Document(doc! { "role": r, "db": d }))
                .collect();
            doc! {
                "authInfo": {
                    "authenticatedUsers": [ { "user": ctx.user.clone(), "db": ctx.db.clone() } ],
                    "authenticatedUserRoles": Bson::Array(roles)
                },
                "ok": 1.0
            }
        }
        None => doc! {
            "authInfo": {
                "authenticatedUsers": [],
                "authenticatedUserRoles": []
            },
            "ok": 1.0
        },
    }
}

// ---------------------------------------------------------------------------
// Database / collection commands
// ---------------------------------------------------------------------------

fn list_databases(cmd: &Document, storage: &Storage, conn: &ConnState) -> Document {
    let name_only = cmd.get_bool("nameOnly").unwrap_or(false);
    let names = storage.list_databases();
    let users_exist = storage.users_exist();
    let mut total_size: i64 = 0;
    let mut dbs: Vec<Bson> = Vec::new();
    let filter = cmd.get_document("filter").ok();
    for n in &names {
        if let Some(ctx) = &conn.auth {
            if users_exist && !ctx_has(storage, ctx, Need::Read, n) {
                continue;
            }
        }
        if let Some(f) = filter {
            let mut probe = doc! { "name": n.clone() };
            if !name_only {
                let size = db_size(storage, n);
                probe.insert("sizeOnDisk", size);
                probe.insert("empty", storage.list_collections(n).is_empty());
            } else {
                probe.insert("sizeOnDisk", 1i64);
                probe.insert("empty", storage.list_collections(n).is_empty());
            }
            if !matches_filter(&probe, f) {
                continue;
            }
        }
        let size = db_size(storage, n);
        total_size += size;
        if name_only {
            dbs.push(Bson::Document(doc! { "name": n.clone() }));
        } else {
            dbs.push(Bson::Document(doc! {
                "name": n.clone(),
                "sizeOnDisk": size,
                "empty": storage.list_collections(n).is_empty()
            }));
        }
    }
    let mut out = doc! {
        "databases": Bson::Array(dbs),
        "totalSize": total_size,
        "ok": 1.0
    };
    if cmd.get_bool("nameOnly").unwrap_or(false) {
        out.insert("totalSize", total_size);
    }
    out
}

fn db_size(storage: &Storage, db: &str) -> i64 {
    let colls = storage.list_collections(db);
    let mut size: i64 = 4096;
    for c in colls {
        let n = storage.count(None, db, &c, &Document::new()).unwrap_or(0);
        size += n * 256 + 1024;
    }
    size
}

fn collection_info(coll: &str) -> Bson {
    Bson::Document(doc! {
        "name": coll,
        "type": "collection",
        "options": Bson::Document(Document::new()),
        "info": { "readOnly": false },
        "idIndex": {
            "v": 2i32,
            "key": { "_id": 1i32 },
            "name": "_id_"
        }
    })
}

fn list_collections(cmd: &Document, db: &str, storage: &Storage, conn: &ConnState) -> Document {
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let name_only = cmd.get_bool("nameOnly").unwrap_or(false);
    let filter = cmd.get_document("filter").ok();
    let names = storage.list_collections(target_db);
    let mut cols: Vec<Bson> = Vec::new();
    for n in &names {
        let info = collection_info(n);
        if let Some(f) = filter {
            if let Bson::Document(d) = &info {
                if !matches_filter(d, f) {
                    continue;
                }
            }
        }
        if name_only {
            cols.push(Bson::Document(doc! { "name": n.clone(), "type": "collection" }));
        } else {
            cols.push(info);
        }
    }
    let _ = conn;
    doc! {
        "cursor": {
            "id": 0i64,
            "ns": format!("{}.$cmd.listCollections", target_db),
            "firstBatch": Bson::Array(cols)
        },
        "ok": 1.0
    }
}

fn create_collection(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let name = match cmd.get_str("create") {
        Ok(n) => n,
        Err(_) => return err_doc(14, "create requires a collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    if storage.collection_exists(target_db, name) {
        return err_code_name(48, "NamespaceExists", &format!("Collection {}.{} already exists.", target_db, name));
    }
    match storage.create_collection(target_db, name) {
        Ok(_) => ok_doc(),
        Err(e) => err_doc(1, &format!("create failed: {e}")),
    }
}

fn drop_collection(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let name = match cmd.get_str("drop") {
        Ok(n) => n,
        Err(_) => return err_doc(14, "drop requires a collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let n_indexes = storage.collection_index_count(target_db, name);
    match storage.drop_collection(target_db, name) {
        Ok(existed) => {
            if existed {
                doc! { "nIndexesWas": n_indexes as i32, "ns": format!("{}.{}", target_db, name), "ok": 1.0 }
            } else {
                err_code_name(26, "NamespaceNotFound", "ns not found")
            }
        }
        Err(e) => err_doc(1, &format!("drop failed: {e}")),
    }
}

fn drop_database(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let target_db = cmd.get_str("$db").unwrap_or(db);
    match storage.drop_database(target_db) {
        Ok(_) => doc! { "dropped": target_db, "ok": 1.0 },
        Err(e) => err_doc(1, &format!("dropDatabase failed: {e}")),
    }
}

fn db_stats(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let colls = storage.list_collections(target_db);
    let mut objects: i64 = 0;
    let mut indexes: i64 = 0;
    for c in &colls {
        objects += storage.count(None, target_db, c, &Document::new()).unwrap_or(0);
        indexes += storage.collection_index_count(target_db, c) as i64;
    }
    doc! {
        "db": target_db,
        "collections": colls.len() as i32,
        "views": 0i32,
        "objects": objects,
        "avgObjSize": 256.0,
        "dataSize": objects * 256,
        "storageSize": objects * 256,
        "indexes": indexes as i32,
        "indexSize": indexes * 1024,
        "totalSize": objects * 256 + indexes * 1024,
        "scaleFactor": 1i32,
        "ok": 1.0
    }
}

fn coll_stats(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let coll = cmd.get_str("collStats").unwrap_or("unknown");
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let count = storage.count(None, target_db, coll, &Document::new()).unwrap_or(0);
    let n_indexes = storage.collection_index_count(target_db, coll);
    doc! {
        "ns": format!("{}.{}", target_db, coll),
        "count": count,
        "size": count * 256,
        "avgObjSize": 256i64,
        "storageSize": count * 256 + 1024,
        "nindexes": n_indexes as i32,
        "totalIndexSize": (n_indexes as i64) * 1024,
        "ok": 1.0
    }
}

fn validate(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let coll = cmd.get_str("validate").unwrap_or("");
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let exists = storage.collection_exists(target_db, coll);
    doc! {
        "ns": format!("{}.{}", target_db, coll),
        "valid": exists,
        "errors": [],
        "warnings": [],
        "ok": 1.0
    }
}

// ---------------------------------------------------------------------------
// CRUD
// ---------------------------------------------------------------------------

fn insert(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let coll = match cmd.get_str("insert") {
        Ok(n) => n,
        Err(_) => return err_code_name(14, "TypeMismatch", "insert requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let docs: Vec<Document> = match cmd.get_array("documents") {
        Ok(arr) => arr.iter().filter_map(|v| v.as_document().cloned()).collect(),
        Err(_) => return err_code_name(14, "TypeMismatch", "insert requires documents array"),
    };
    if docs.is_empty() {
        return err_code_name(2, "BadValue", "insert documents array must not be empty");
    }
    let ordered = cmd.get_bool("ordered").unwrap_or(true);
    match storage.insert(txn, target_db, coll, docs, ordered) {
        Ok(outcome) => {
            let n = outcome.inserted.len() as i32;
            let mut reply = doc! { "n": n, "ok": 1.0 };
            if !outcome.errors.is_empty() {
                let errs: Vec<Bson> = outcome
                    .errors
                    .iter()
                    .map(|(i, e)| {
                        Bson::Document(doc! {
                            "index": *i as i32,
                            "code": e.code,
                            "errmsg": e.message.clone()
                        })
                    })
                    .collect();
                reply.insert("writeErrors", Bson::Array(errs));
            }
            reply
        }
        Err(e) => storage_err(e),
    }
}

fn find(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let coll = match cmd.get_str("find") {
        Ok(n) => n,
        Err(_) => return err_code_name(14, "TypeMismatch", "find requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let filter = cmd.get_document("filter").cloned().unwrap_or_default();
    let sort = cmd.get_document("sort").ok().cloned();
    let projection = cmd.get_document("projection").ok().cloned();
    let skip = cmd.get("skip").and_then(as_i64);
    let mut limit = cmd.get("limit").and_then(as_i64);
    let mut single_batch = cmd.get_bool("singleBatch").unwrap_or(false);
    if let Some(l) = limit {
        if l < 0 {
            limit = Some(-l);
            single_batch = true;
        } else if l == 0 {
            limit = None;
        }
    }
    let mut batch_size = cmd.get("batchSize").and_then(as_i64).map(|n| n.max(0) as usize).unwrap_or(101);
    if single_batch {
        if let Some(l) = limit {
            batch_size = (l as usize).min(if batch_size == 0 { l as usize } else { batch_size });
        }
    }

    match storage.find(txn, target_db, coll, &filter, sort.as_ref(), skip, limit, projection.as_ref()) {
        Ok(docs) => {
            let ns = format!("{}.{}", target_db, coll);
            make_cursor_reply(&ns, docs, batch_size, single_batch)
        }
        Err(e) => storage_err(e),
    }
}

fn update(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let coll = match cmd.get_str("update") {
        Ok(n) => n,
        Err(_) => return err_code_name(14, "TypeMismatch", "update requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let updates = match cmd.get_array("updates") {
        Ok(a) => a.clone(),
        Err(_) => return err_code_name(14, "TypeMismatch", "update requires updates array"),
    };
    let ordered = cmd.get_bool("ordered").unwrap_or(true);
    let mut n: i64 = 0;
    let mut n_modified: i64 = 0;
    let mut upserted: Vec<Bson> = Vec::new();
    let mut write_errors: Vec<Bson> = Vec::new();

    for (idx, u) in updates.iter().enumerate() {
        let Some(udoc) = u.as_document() else {
            continue;
        };
        let filter = udoc.get_document("q").cloned().unwrap_or_default();
        let Some(u_bso) = udoc.get("u") else {
            write_errors.push(Bson::Document(doc! { "index": idx as i32, "code": 9, "errmsg": "update document requires 'u'" }));
            if ordered { break; }
            continue;
        };
        let spec = match UpdateSpec::from_bson(u_bso) {
            Ok(s) => s,
            Err(e) => {
                write_errors.push(Bson::Document(doc! { "index": idx as i32, "code": e.code, "errmsg": e.message }));
                if ordered { break; }
                continue;
            }
        };
        let multi = udoc.get_bool("multi").unwrap_or(false);
        let upsert = udoc.get_bool("upsert").unwrap_or(false);
        match storage.update(txn, target_db, coll, &filter, &spec, multi, upsert) {
            Ok(out) => {
                n += out.matched;
                n_modified += out.modified;
                if let Some(id) = out.upserted_id {
                    upserted.push(Bson::Document(doc! { "index": idx as i32, "_id": id }));
                }
            }
            Err(e) => {
                let code = e.code;
                write_errors.push(Bson::Document(doc! { "index": idx as i32, "code": code, "errmsg": e.message }));
                if ordered { break; }
            }
        }
    }

    let mut reply = doc! { "n": n, "nModified": n_modified, "ok": 1.0 };
    if !upserted.is_empty() {
        reply.insert("upserted", Bson::Array(upserted));
    }
    if !write_errors.is_empty() {
        reply.insert("writeErrors", Bson::Array(write_errors));
    }
    reply
}

fn delete(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let coll = match cmd.get_str("delete") {
        Ok(n) => n,
        Err(_) => return err_code_name(14, "TypeMismatch", "delete requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let deletes = match cmd.get_array("deletes") {
        Ok(a) => a.clone(),
        Err(_) => return err_code_name(14, "TypeMismatch", "delete requires deletes array"),
    };
    let mut n: i64 = 0;
    for d in deletes.iter() {
        let Some(ddoc) = d.as_document() else { continue };
        let filter = ddoc.get_document("q").cloned().unwrap_or_default();
        let limit = ddoc.get("limit").and_then(as_i64).unwrap_or(0);
        let lim = if limit == 1 { Some(1) } else { None };
        match storage.delete(txn, target_db, coll, &filter, lim) {
            Ok(removed) => n += removed,
            Err(e) => return storage_err(e),
        }
    }
    doc! { "n": n, "ok": 1.0 }
}

fn count(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let coll = match cmd.get_str("count") {
        Ok(n) => n,
        Err(_) => return err_code_name(14, "TypeMismatch", "count requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let filter = cmd.get_document("query").cloned().unwrap_or_default();
    let skip = cmd.get("skip").and_then(as_i64);
    let limit = cmd.get("limit").and_then(as_i64).filter(|n| *n > 0);
    match storage.find(txn, target_db, coll, &filter, None, skip, limit, None) {
        Ok(docs) => doc! { "n": docs.len() as i32, "ok": 1.0 },
        Err(e) => storage_err(e),
    }
}

fn distinct(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let coll = match cmd.get_str("distinct") {
        Ok(n) => n,
        Err(_) => return err_code_name(14, "TypeMismatch", "distinct requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let key = cmd.get_str("key").unwrap_or("");
    let filter = cmd.get_document("query").cloned().unwrap_or_default();
    match storage.distinct(txn, target_db, coll, key, &filter) {
        Ok(values) => doc! { "values": Bson::Array(values), "ok": 1.0 },
        Err(e) => storage_err(e),
    }
}

fn get_more(cmd: &Document) -> Document {
    let id = cmd.get_i64("getMore").unwrap_or(0);
    let coll = cmd.get_str("collection").unwrap_or("unknown");
    let db = cmd.get_str("$db").unwrap_or("admin");
    let batch_size = cmd.get("batchSize").and_then(as_i64).unwrap_or(101).max(1) as usize;
    let (batch, next_id, ns) = take_cursor_batch(id, batch_size);
    let ns = if ns.is_empty() { format!("{}.{}", db, coll) } else { ns };
    let arr: Vec<Bson> = batch.into_iter().map(Bson::Document).collect();
    doc! {
        "cursor": {
            "id": next_id,
            "ns": ns,
            "nextBatch": Bson::Array(arr)
        },
        "ok": 1.0
    }
}

fn kill_cursors(cmd: &Document) -> Document {
    let cursors = cmd.get_array("cursors").cloned().unwrap_or_default();
    let mut killed: Vec<Bson> = Vec::new();
    let mut not_found: Vec<Bson> = Vec::new();
    let mut guard = cursor_store().lock().unwrap();
    for c in cursors {
        if let Some(id) = as_i64(&c) {
            if guard.remove(&id).is_some() {
                killed.push(c);
            } else {
                not_found.push(c);
            }
        }
    }
    doc! {
        "cursorsKilled": Bson::Array(killed),
        "cursorsNotFound": Bson::Array(not_found),
        "cursorsAlive": Bson::Array(vec![]),
        "cursorsUnknown": Bson::Array(vec![]),
        "ok": 1.0
    }
}

fn find_and_modify(cmd: &Document, db: &str, storage: &Storage, cmd_name: &str, txn: Option<i64>) -> Document {
    let coll = cmd.get_str(cmd_name).unwrap_or("").to_string();
    let target_db = cmd.get_str("$db").unwrap_or(db).to_string();
    let filter = cmd
        .get_document("query")
        .or_else(|_| cmd.get_document("filter"))
        .cloned()
        .unwrap_or_default();
    let sort = cmd.get_document("sort").ok().cloned();
    let fields = cmd.get_document("fields").or_else(|_| cmd.get_document("projection")).ok().cloned();
    let remove = cmd.get_bool("remove").unwrap_or(false) || cmd_name.eq_ignore_ascii_case("findOneAndDelete");
    let new_opt = cmd.get_bool("new").unwrap_or(false) || cmd.get_bool("returnNewDocument").unwrap_or(false);
    let upsert = cmd.get_bool("upsert").unwrap_or(false);

    let before = match storage.find(txn, &target_db, &coll, &filter, sort.as_ref(), Some(0), Some(1), None) {
        Ok(v) => v.into_iter().next(),
        Err(e) => return storage_err(e),
    };

    let project_opt = |d: Option<Document>| -> Bson {
        match d {
            Some(d) => match &fields {
                Some(p) => Bson::Document(crate::expr::project(&d, p)),
                None => Bson::Document(d),
            },
            None => Bson::Null,
        }
    };

    if remove {
        let mut found = false;
        if let Some(ref doc_before) = before {
            let id = doc_before.get("_id").cloned().unwrap_or(Bson::Null);
            match storage.delete(txn, &target_db, &coll, &doc! { "_id": id }, Some(1)) {
                Ok(n) => found = n > 0,
                Err(e) => return storage_err(e),
            }
        }
        return doc! {
            "lastErrorObject": { "n": if found { 1i32 } else { 0i32 } },
            "value": project_opt(before),
            "ok": 1.0
        };
    }

    let update_bso = match cmd.get("update").or_else(|| cmd.get("replacement")) {
        Some(u) => u.clone(),
        None => {
            return doc! {
                "lastErrorObject": { "n": 0i32, "updatedExisting": before.is_some() },
                "value": project_opt(before),
                "ok": 1.0
            }
        }
    };
    let spec = match UpdateSpec::from_bson(&update_bso) {
        Ok(s) => s,
        Err(e) => return storage_err(e),
    };
    // When a sort was supplied, update the document we actually selected.
    let target_filter = match &before {
        Some(d) => doc! { "_id": d.get("_id").cloned().unwrap_or(Bson::Null) },
        None => filter.clone(),
    };
    let out = match storage.update(txn, &target_db, &coll, &target_filter, &spec, false, upsert) {
        Ok(o) => o,
        Err(e) => return storage_err(e),
    };
    let updated_existing = before.is_some() && out.upserted_id.is_none();
    let upserted_id = out.upserted_id.clone();

    // Fetch resulting document.
    let after: Option<Document> = if let Some(id) = &upserted_id {
        storage
            .find(txn, &target_db, &coll, &doc! { "_id": id.clone() }, None, Some(0), Some(1), None)
            .ok()
            .and_then(|v| v.into_iter().next())
    } else if let Some(ref b) = before {
        let id = b.get("_id").cloned().unwrap_or(Bson::Null);
        storage
            .find(txn, &target_db, &coll, &doc! { "_id": id }, None, Some(0), Some(1), None)
            .ok()
            .and_then(|v| v.into_iter().next())
    } else {
        None
    };

    let value = if new_opt { after.clone() } else { before.clone() };
    let mut leo = doc! {
        "n": if updated_existing || upserted_id.is_some() { 1i32 } else { 0i32 },
        "updatedExisting": updated_existing
    };
    if let Some(id) = upserted_id {
        leo.insert("upserted", id);
    }
    doc! {
        "lastErrorObject": leo,
        "value": project_opt(value),
        "ok": 1.0
    }
}

// ---------------------------------------------------------------------------
// Indexes
// ---------------------------------------------------------------------------

fn default_index_name(keys: &Document) -> String {
    let mut parts = Vec::new();
    for (k, v) in keys.iter() {
        let dir = to_i64(Some(v), 1);
        parts.push(format!("{}_{}", k, dir));
    }
    parts.join("_")
}

fn create_indexes(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let coll = match cmd.get_str("createIndexes") {
        Ok(n) => n.to_string(),
        Err(_) => return err_code_name(14, "TypeMismatch", "createIndexes requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db).to_string();
    let indexes = cmd.get_array("indexes").cloned().unwrap_or_default();
    let existed = storage.collection_exists(&target_db, &coll);
    if !existed {
        let _ = storage.create_collection(&target_db, &coll);
    }
    let before = storage.collection_index_count(&target_db, &coll);
    let mut created: Vec<String> = Vec::new();

    for idx in indexes {
        let Some(idx_doc) = idx.as_document() else { continue };
        let Some(keys) = idx_doc.get_document("key").ok().cloned() else {
            return err_code_name(14, "TypeMismatch", "index specification requires a 'key' document");
        };
        let name = idx_doc
            .get_str("name")
            .map(|s| s.to_string())
            .unwrap_or_else(|_| default_index_name(&keys));
        let unique = idx_doc.get_bool("unique").unwrap_or(false);
        let sparse = idx_doc.get_bool("sparse").unwrap_or(false);
        let expire = idx_doc.get("expireAfterSeconds").and_then(as_i64);
        let mut key_pairs = Vec::new();
        for (f, v) in keys.iter() {
            let dir = to_i64(Some(v), 1) as i32;
            key_pairs.push((f.clone(), if dir < 0 { -1 } else { 1 }));
        }
        if key_pairs.is_empty() {
            return err_code_name(67, "CannotCreateIndex", "index key cannot be empty");
        }
        let spec = IndexSpec {
            name: name.clone(),
            keys: key_pairs,
            unique,
            sparse,
            expire_after_seconds: expire,
        };
        let already = storage.list_indexes(&target_db, &coll).iter().any(|d| d.get_str("name") == Ok(name.as_str()));
        if !already {
            if let Err(e) = storage.create_index(txn, &target_db, &coll, spec) {
                return storage_err(e);
            }
            created.push(name);
        }
    }
    let after = storage.collection_index_count(&target_db, &coll);
    let mut reply = doc! {
        "createdCollectionAutomatically": !existed,
        "numIndexesBefore": before as i32,
        "numIndexesAfter": after as i32,
        "ok": 1.0
    };
    if created.is_empty() {
        reply.insert("note", "all indexes already exist");
    } else {
        reply.insert("createdIndexes", Bson::Array(created.into_iter().map(Bson::String).collect()));
    }
    reply
}

fn list_indexes(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let coll = match cmd.get_str("listIndexes") {
        Ok(n) => n,
        Err(_) => return err_code_name(14, "TypeMismatch", "listIndexes requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    if !storage.collection_exists(target_db, coll) {
        return err_code_name(26, "NamespaceNotFound", &format!("ns does not exist: {}.{}", target_db, coll));
    }
    let indexes = storage.list_indexes(target_db, coll);
    let batch_size = cmd.get_document("cursor").ok().and_then(|c| c.get("batchSize")).and_then(as_i64).unwrap_or(101).max(1) as usize;
    let ns = format!("{}.$cmd.listIndexes.{}", target_db, coll);
    let arr: Vec<Bson> = indexes.into_iter().map(Bson::Document).collect();
    let _ = batch_size;
    doc! {
        "cursor": {
            "id": 0i64,
            "ns": ns,
            "firstBatch": Bson::Array(arr)
        },
        "ok": 1.0
    }
}

fn drop_indexes(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let coll = match cmd.get_str("dropIndexes") {
        Ok(n) => n,
        Err(_) => return err_code_name(14, "TypeMismatch", "dropIndexes requires collection name"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db);
    if !storage.collection_exists(target_db, coll) {
        return err_code_name(26, "NamespaceNotFound", &format!("ns not found {}.{}", target_db, coll));
    }
    let before = storage.collection_index_count(target_db, coll);
    let arg = cmd.get("index");
    let name_to_drop: String = match arg {
        Some(Bson::String(s)) => s.clone(),
        Some(Bson::Document(key_doc)) => {
            // Locate the index whose key pattern equals the requested key document.
            let mut found = None;
            for d in storage.list_indexes(target_db, coll) {
                if let Ok(k) = d.get_document("key") {
                    if k == key_doc {
                        found = d.get_str("name").ok().map(|s| s.to_string());
                        break;
                    }
                }
            }
            match found {
                Some(n) => n,
                None => return err_code_name(27, "IndexNotFound", "index not found"),
            }
        }
        _ => return err_code_name(14, "TypeMismatch", "dropIndexes requires an index name or key pattern"),
    };
    if name_to_drop == "_id_" {
        return err_code_name(72, "InvalidOptions", "cannot drop _id index");
    }
    match storage.drop_index(target_db, coll, &name_to_drop) {
        Ok(true) => doc! { "nIndexesWas": before as i32, "msg": "non-_id indexes dropped for collection", "ok": 1.0 },
        Ok(false) => err_code_name(27, "IndexNotFound", &format!("index not found with name [{}]", name_to_drop)),
        Err(e) => storage_err(e),
    }
}

fn coll_mod(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let coll = cmd.get_str("collMod").unwrap_or("");
    let target_db = cmd.get_str("$db").unwrap_or(db);
    if let Ok(idx) = cmd.get_document("index") {
        let index_name = if let Ok(n) = idx.get_str("name") {
            n.to_string()
        } else if let Ok(key) = idx.get_document("key") {
            let mut found = None;
            for d in storage.list_indexes(target_db, coll) {
                if let Ok(k) = d.get_document("key") {
                    if k == key {
                        found = d.get_str("name").ok().map(|s| s.to_string());
                        break;
                    }
                }
            }
            match found {
                Some(n) => n,
                None => return err_code_name(27, "IndexNotFound", "index not found"),
            }
        } else {
            return err_code_name(14, "TypeMismatch", "collMod.index requires name or key");
        };
        let ttl = if idx.contains_key("expireAfterSeconds") {
            idx.get("expireAfterSeconds").and_then(as_i64)
        } else {
            // preserve existing value
            storage
                .list_indexes(target_db, coll)
                .into_iter()
                .find(|d| d.get_str("name") == Ok(index_name.as_str()))
                .and_then(|d| d.get("expireAfterSeconds").and_then(as_i64))
        };
        match storage.set_index_ttl(target_db, coll, &index_name, ttl) {
            Ok(true) => return doc! { "ok": 1.0 },
            Ok(false) => return err_code_name(27, "IndexNotFound", "index not found"),
            Err(e) => return storage_err(e),
        }
    }
    ok_doc()
}

fn rename_collection(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let from = match cmd.get_str("renameCollection") {
        Ok(s) => s,
        Err(_) => return err_code_name(14, "TypeMismatch", "renameCollection requires a namespace"),
    };
    let to = match cmd.get_str("to") {
        Ok(s) => s,
        Err(_) => return err_code_name(14, "TypeMismatch", "renameCollection requires 'to'"),
    };
    let drop_target = cmd.get_bool("dropTarget").unwrap_or(false);
    let _ = db;
    match storage.rename_collection_ns(from, to, drop_target) {
        Ok(true) => ok_doc(),
        Ok(false) => err_code_name(26, "NamespaceNotFound", &format!("source namespace does not exist: {}", from)),
        Err(e) => storage_err(e),
    }
}

fn explain(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let inner = match cmd.get_document("explain") {
        Ok(d) => d.clone(),
        Err(_) => return err_code_name(14, "TypeMismatch", "explain requires a command document"),
    };
    let inner_name = first_key(&inner).unwrap_or("find").to_string();
    let lower = inner_name.to_lowercase();
    let target_db = inner.get_str("$db").unwrap_or(db);
    let coll = match lower.as_str() {
        "find" | "count" | "distinct" | "aggregate" | "delete" | "update" => {
            inner.get_str(&inner_name).unwrap_or("")
        }
        _ => inner.get_str(&inner_name).unwrap_or(""),
    };
    let filter = inner
        .get_document("filter")
        .or_else(|_| inner.get_document("query"))
        .cloned()
        .unwrap_or_default();
    let sort = inner.get_document("sort").ok().cloned();
    let (stage, index_name) = if coll.is_empty() {
        ("EOF".to_string(), None)
    } else {
        storage.plan_summary(target_db, coll, &filter, sort.as_ref())
    };
    let winning_plan = match stage.as_str() {
        "IXSCAN" => Bson::Document(doc! {
            "stage": "FETCH",
            "inputStage": {
                "stage": "IXSCAN",
                "indexName": index_name.clone().unwrap_or_default()
            }
        }),
        "IDHACK" => Bson::Document(doc! { "stage": "IDHACK" }),
        "COLLSCAN" => Bson::Document(doc! { "stage": "COLLSCAN", "direction": "forward" }),
        _ => Bson::Document(doc! { "stage": "EOF" }),
    };
    let ns = format!("{}.{}", target_db, coll);
    let mut out = doc! {
        "queryPlanner": {
            "plannerVersion": 1i32,
            "namespace": ns,
            "indexFilterSet": false,
            "winningPlan": winning_plan,
            "rejectedPlans": []
        },
        "command": inner.clone(),
        "serverInfo": { "host": "mongorust", "port": 27018i32 },
        "ok": 1.0
    };

    let verbosity = cmd.get_str("verbosity").unwrap_or("executionStats");
    if verbosity != "queryPlanner" {
        let started = Instant::now();
        let (returned, examined) = if lower == "find" && !coll.is_empty() {
            let skip = inner.get("skip").and_then(as_i64);
            let limit = inner.get("limit").and_then(as_i64).map(|l| l.abs());
            let proj = inner.get_document("projection").ok().cloned();
            let res = storage
                .find(txn, target_db, coll, &filter, sort.as_ref(), skip, limit, proj.as_ref())
                .unwrap_or_default();
            let total = storage.count(txn, target_db, coll, &filter).unwrap_or(0);
            let examined = if stage == "COLLSCAN" {
                storage.count(txn, target_db, coll, &Document::new()).unwrap_or(total)
            } else {
                total
            };
            (res.len() as i64, examined.max(res.len() as i64))
        } else {
            (0, 0)
        };
        out.insert(
            "executionStats",
            Bson::Document(doc! {
                "executionSuccess": true,
                "nReturned": returned,
                "executionTimeMillis": started.elapsed().as_millis() as i64,
                "totalKeysExamined": if stage == "COLLSCAN" { 0i64 } else { examined },
                "totalDocsExamined": examined
            }),
        );
    }
    out
}

// ---------------------------------------------------------------------------
// Aggregation
// ---------------------------------------------------------------------------

fn pipeline_writes(pipeline: &[Bson]) -> Option<String> {
    let mut out_ns: Option<String> = None;
    for stage in pipeline {
        let Some(sd) = stage.as_document() else { continue };
        if let Some(v) = sd.get("$out") {
            match v {
                Bson::String(s) => out_ns = Some(s.clone()),
                Bson::Document(d) => {
                    if let Ok(db) = d.get_str("db") {
                        out_ns = Some(db.to_string());
                    }
                }
                _ => {}
            }
        }
        if let Some(Bson::Document(d)) = sd.get("$merge") {
            if let Ok(into) = d.get_str("into") {
                let db_name = match into.split_once('.') {
                    Some((a, _)) => a,
                    None => d.get_str("db").unwrap_or(""),
                };
                out_ns = Some(db_name.to_string());
            } else if let Some(Bson::Document(target)) = d.get("into") {
                out_ns = Some(target.get_str("db").unwrap_or("").to_string());
            }
        }
    }
    out_ns
}

fn aggregate_cmd(cmd: &Document, db: &str, storage: &Storage, txn: Option<i64>) -> Document {
    let coll_val = cmd.get("aggregate");
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let pipeline = cmd.get_array("pipeline").cloned().unwrap_or_default();
    let batch_size = cmd
        .get_document("cursor")
        .ok()
        .and_then(|c| c.get("batchSize"))
        .and_then(as_i64)
        .map(|n| n.max(0) as usize)
        .unwrap_or(101);

    if let Some(Bson::Int32(1)) = coll_val {
        // Database-level aggregate (e.g. $currentOp, $listLocalSessions). Return an
        // empty cursor, which is what single-node deployments produce for these.
        return doc! {
            "cursor": { "id": 0i64, "ns": format!("{}.$cmd.aggregate", target_db), "firstBatch": Bson::Array(vec![]) },
            "ok": 1.0
        };
    }

    let coll = match coll_val.and_then(|v| v.as_str()) {
        Some(n) => n,
        None => return err_code_name(14, "TypeMismatch", "aggregate requires collection name"),
    };

    match aggregate::run(storage, txn, target_db, coll, &pipeline) {
        Ok(docs) => {
            let ns = format!("{}.{}", target_db, coll);
            make_cursor_reply(&ns, docs, batch_size, false)
        }
        Err(e) => storage_err(e),
    }
}

// ---------------------------------------------------------------------------
// Authentication / authorization
// ---------------------------------------------------------------------------

pub fn new_connection_state() -> ConnState {
    ConnState::new()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Need {
    Read,
    Write,
    UserAdmin,
    Cluster,
}

fn ctx_has(storage: &Storage, ctx: &AuthCtx, need: Need, target_db: &str) -> bool {
    let mut visited = std::collections::HashSet::new();
    for (role, role_db) in &ctx.roles {
        if role_grants(storage, role, role_db, need, target_db, 0, &mut visited) {
            return true;
        }
    }
    false
}

fn role_grants(
    storage: &Storage,
    role: &str,
    role_db: &str,
    need: Need,
    target_db: &str,
    depth: usize,
    visited: &mut std::collections::HashSet<(String, String)>,
) -> bool {
    if depth > 8 {
        return false;
    }
    let key = (role.to_string(), role_db.to_string());
    if !visited.insert(key) {
        return false;
    }
    // Built-in roles.
    if role_db == "admin" {
        match role {
            "root" => return true,
            "readAnyDatabase" => {
                if need == Need::Read {
                    return true;
                }
            }
            "readWriteAnyDatabase" | "dbAdminAnyDatabase" => {
                if matches!(need, Need::Read | Need::Write) {
                    return true;
                }
            }
            "userAdminAnyDatabase" => {
                if need == Need::UserAdmin {
                    return true;
                }
            }
            "clusterAdmin" | "clusterManager" | "clusterMonitor" | "hostManager" => {
                if need == Need::Cluster {
                    return true;
                }
            }
            _ => {}
        }
    } else {
        let same_db = role_db == target_db;
        match role {
            "read" if same_db && need == Need::Read => return true,
            "readWrite" | "dbAdmin" if same_db && matches!(need, Need::Read | Need::Write) => return true,
            "dbOwner" if same_db && matches!(need, Need::Read | Need::Write | Need::UserAdmin) => return true,
            "userAdmin" if same_db && need == Need::UserAdmin => return true,
            _ => {}
        }
    }

    // Custom role stored in admin.system.roles.
    if let Some(doc) = storage.role_doc(role_db, role) {
        if let Ok(privs) = doc.get_array("privileges") {
            for p in privs {
                let Some(pd) = p.as_document() else { continue };
                let Some(res) = pd.get_document("resource").ok() else { continue };
                let rdb = res.get_str("db").unwrap_or("");
                let actions: Vec<&str> = pd
                    .get_array("actions")
                    .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
                    .unwrap_or_default();
                match need {
                    Need::Cluster => {
                        if (rdb == "cluster" || rdb.is_empty())
                            && actions.iter().any(|a| {
                                matches!(
                                    *a,
                                    "anyAction"
                                        | "serverStatus"
                                        | "replSetGetStatus"
                                        | "replSetGetConfig"
                                        | "replSetInitiate"
                                        | "replSetReconfig"
                                        | "hostInfo"
                                        | "getParameter"
                                        | "getCmdLineOpts"
                                        | "getLog"
                                        | "listDatabases"
                                        | "currentOp"
                                        | "killop"
                                        | "fsync"
                                        | "setParameter"
                                        | "setFeatureCompatibilityVersion"
                                        | "shutdown"
                                        | "compact"
                                        | "addShard"
                                        | "listShards"
                                        | "enableSharding"
                                        | "shardCollection"
                                )
                            })
                        {
                            return true;
                        }
                    }
                    Need::Read | Need::Write | Need::UserAdmin => {
                        let db_ok = rdb == target_db || rdb.is_empty() || (rdb == "cluster" && actions.iter().any(|a| *a == "anyAction"));
                        if db_ok {
                            let action_ok = actions.iter().any(|a| match need {
                                Need::Read => matches!(
                                    *a,
                                    "anyAction"
                                        | "find"
                                        | "listCollections"
                                        | "listIndexes"
                                        | "dbStats"
                                        | "collStats"
                                        | "killCursors"
                                        | "listDatabases"
                                ),
                                Need::Write => matches!(
                                    *a,
                                    "anyAction"
                                        | "insert"
                                        | "update"
                                        | "remove"
                                        | "createCollection"
                                        | "dropCollection"
                                        | "createIndex"
                                        | "dropIndex"
                                        | "collMod"
                                        | "renameCollectionSameDB"
                                        | "convertToCapped"
                                        | "compact"
                                        | "bypassDocumentValidation"
                                ),
                                Need::UserAdmin => matches!(
                                    *a,
                                    "anyAction"
                                        | "createUser"
                                        | "dropUser"
                                        | "updateUser"
                                        | "viewUser"
                                        | "grantRole"
                                        | "revokeRole"
                                        | "createRole"
                                        | "dropRole"
                                        | "updateRole"
                                        | "viewRole"
                                        | "grantPrivilege"
                                        | "revokePrivilege"
                                ),
                                Need::Cluster => false,
                            });
                            if action_ok {
                                return true;
                            }
                        }
                    }
                }
            }
        }
        // Inherited roles.
        if let Ok(roles) = doc.get_array("roles") {
            for r in parse_roles(Some(&Bson::Array(roles.clone())), role_db) {
                if role_grants(storage, &r.0, &r.1, need, target_db, depth + 1, visited) {
                    return true;
                }
            }
        }
    }
    false
}

fn authorize(cmd: &Document, lower: &str, db: &str, storage: &Storage, ctx: &AuthCtx) -> Result<(), Document> {
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let deny = |what: &str| -> Result<(), Document> {
        Err(err_code_name(
            13,
            "Unauthorized",
            &format!("not authorized on {} to execute command {}", target_db, what),
        ))
    };
    let need_db = match lower {
        "find" | "count" | "distinct" | "explain" | "collstats" | "dbstats" | "listcollections"
        | "listindexes" | "validate" | "datasize" | "mapreduce" | "getmore" => Some(Need::Read),
        "aggregate" => {
            let pipeline = cmd.get_array("pipeline").cloned().unwrap_or_default();
            if pipeline_writes(&pipeline).is_some() {
                Some(Need::Write)
            } else {
                Some(Need::Read)
            }
        }
        "insert" | "update" | "delete" | "findandmodify" | "findoneandupdate" | "findoneanddelete"
        | "findoneandreplace" | "createindexes" | "dropindexes" | "create" | "drop" | "collmod"
        | "reindex" | "compact" | "dropdatabase" | "convertToCapped" => Some(Need::Write),
        "createuser" | "dropuser" | "updateuser" | "grantrolestouser" | "revokerolesfromuser"
        | "createrole" | "droprole" | "updaterole" | "grantprivilegestorole"
        | "revokeprivilegesfromrole" => Some(Need::UserAdmin),
        "usersinfo" => {
            // usersInfo is allowed for one's own user; otherwise needs userAdmin (checked in handler).
            return Ok(());
        }
        "rolesinfo" => return Ok(()),
        "renmaecollection" => None,
        "renamecollection" => {
            let from_db = cmd.get_str("renameCollection").ok().and_then(|s| s.split_once('.').map(|(d, _)| d)).unwrap_or("");
            let to_db = cmd.get_str("to").ok().and_then(|s| s.split_once('.').map(|(d, _)| d)).unwrap_or("");
            if !ctx_has(storage, ctx, Need::Write, from_db) {
                return deny("renameCollection");
            }
            if !to_db.is_empty() && !ctx_has(storage, ctx, Need::Write, to_db) {
                return deny("renameCollection");
            }
            return Ok(());
        }
        "listdatabases" => return Ok(()),
        "serverstatus" | "hostinfo" | "getparameter" | "getcmdlineopts" | "getlog" | "replsetgetstatus"
        | "replsetgetconfig" | "replsetinitiate" | "replsetreconfig" | "replsetstepdown" | "replsetfreeze"
        | "replsetmaintenance" | "addshard" | "removeshard" | "listshards" | "enablesharding"
        | "shardcollection" | "split" | "movechunk" | "currentop" | "killop" | "fsync" | "setparameter"
        | "setfeaturecompatibilityversion" | "flushrouterconfig" | "getdefaultrwconcern"
        | "setdefaultrwconcern" | "setfreemonitoringstatus" | "configurefailpoint" | "appendoplognote"
        | "resync" | "applyops" | "shutdown" | "copydb" | "clonecollection" => {
            if ctx_has(storage, ctx, Need::Cluster, "admin") {
                return Ok(());
            }
            return deny(lower);
        }
        _ => None,
    };
    if let Some(need) = need_db {
        if !ctx_has(storage, ctx, need, target_db) {
            return deny(lower);
        }
    }
    Ok(())
}

fn parse_roles(val: Option<&Bson>, default_db: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut push = |r: String, d: String| {
        if !out.iter().any(|(a, b)| *a == r && *b == d) {
            out.push((r, d));
        }
    };
    match val {
        Some(Bson::Array(arr)) => {
            for item in arr {
                match item {
                    Bson::String(s) => push(s.clone(), default_db.to_string()),
                    Bson::Document(d) => {
                        if let Ok(role) = d.get_str("role") {
                            let rdb = d.get_str("db").unwrap_or(default_db);
                            push(role.to_string(), rdb.to_string());
                        }
                    }
                    _ => {}
                }
            }
        }
        Some(Bson::String(s)) => push(s.clone(), default_db.to_string()),
        _ => {}
    }
    out
}

fn roles_to_docs(roles: &[(String, String)]) -> Vec<Document> {
    roles
        .iter()
        .map(|(r, d)| doc! { "role": r.clone(), "db": d.clone() })
        .collect()
}

fn roles_of_user_doc(doc: &Document, default_db: &str) -> Vec<(String, String)> {
    parse_roles(doc.get("roles"), default_db)
}

fn auth_ctx_from_user_doc(doc: &Document) -> AuthCtx {
    let user = doc.get_str("user").unwrap_or("").to_string();
    let db = doc.get_str("db").unwrap_or("admin").to_string();
    let roles = roles_of_user_doc(doc, &db);
    AuthCtx { user, db, roles }
}

fn sasl_supported_mechs(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let target = cmd.get_str("saslSupportedMechs").unwrap_or("");
    let (udb, user) = match target.split_once('.') {
        Some((u, p)) => (u, p),
        None => (db, target),
    };
    let mechs: Vec<Bson> = if storage.user_doc(udb, user).is_some() {
        vec![Bson::String("SCRAM-SHA-256".to_string())]
    } else {
        vec![]
    };
    doc! { "saslSupportedMechs": Bson::Array(mechs), "ok": 1.0 }
}

fn sasl_start(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let mechanism = cmd.get_str("mechanism").unwrap_or("");
    if mechanism != "SCRAM-SHA-256" {
        return err_code_name(2, "BadValue", "Only SCRAM-SHA-256 is supported");
    }
    let target_db = cmd.get_str("$db").unwrap_or(db);
    let payload = match cmd.get("payload") {
        Some(Bson::Binary(b)) => b.bytes.clone(),
        Some(Bson::String(s)) => s.as_bytes().to_vec(),
        _ => return err_code_name(14, "TypeMismatch", "saslStart requires payload"),
    };

    match auth::sasl_start(target_db, &payload) {
        Ok(mut start) => {
            let conv_id = start.get_i64("__conv_id").unwrap_or(0);
            let username = start.get_str("__username").unwrap_or("").to_string();
            for k in ["__conv_id", "__username", "__server_nonce"] {
                start.remove(k);
            }
            let Some(user_doc) = storage.user_doc(target_db, &username) else {
                return err_code_name(18, "AuthenticationFailed", "Authentication failed.");
            };
            let Some(user) = auth::user_from_doc(&user_doc) else {
                return err_code_name(18, "AuthenticationFailed", "Authentication failed.");
            };
            match auth::build_server_first(conv_id, &user.salt, user.iterations) {
                Ok((_payload_str, doc)) => doc,
                Err(e) => err_code_name(18, "AuthenticationFailed", &format!("Authentication failed: {e}")),
            }
        }
        Err(e) => {
            if std::env::var_os("MONGORUST_DEBUG").is_some() {
                eprintln!("[auth] saslStart failed: {}", e);
            }
            err_code_name(18, "AuthenticationFailed", &format!("Authentication failed: {e}"))
        }
    }
}

fn sasl_continue(cmd: &Document, storage: &Storage, conn: &mut ConnState) -> Document {
    let conv_id = cmd.get_i32("conversationId").unwrap_or(0) as i64;
    let payload = match cmd.get("payload") {
        Some(Bson::Binary(b)) => b.bytes.clone(),
        Some(Bson::String(s)) => s.as_bytes().to_vec(),
        _ => return err_code_name(14, "TypeMismatch", "saslContinue requires payload"),
    };
    let Some((username, user_db)) = auth::conversation_user(conv_id) else {
        return err_code_name(18, "AuthenticationFailed", "Authentication failed: no conversation");
    };
    let Some(user_doc) = storage.user_doc(&user_db, &username) else {
        return err_code_name(18, "AuthenticationFailed", "Authentication failed.");
    };
    let Some(user) = auth::user_from_doc(&user_doc) else {
        return err_code_name(18, "AuthenticationFailed", "Authentication failed.");
    };
    match auth::sasl_continue(conv_id, &payload, &user) {
        Ok(resp) => {
            conn.auth = Some(auth_ctx_from_user_doc(&user_doc));
            resp
        }
        Err(e) => {
            if std::env::var_os("MONGORUST_DEBUG").is_some() {
                eprintln!("[auth] saslContinue failed: {}", e);
            }
            err_code_name(18, "AuthenticationFailed", &format!("Authentication failed: {e}"))
        }
    }
}

// ---------------------------------------------------------------------------
// Users and roles
// ---------------------------------------------------------------------------

fn replace_admin_doc(storage: &Storage, coll: &str, old_id: &Bson, new_doc: Document) -> Result<(), StorageError> {
    storage.delete(None, "admin", coll, &doc! { "_id": old_id.clone() }, Some(1))?;
    let mut docs = vec![new_doc];
    if let Some(d) = docs.pop() {
        storage.insert(None, "admin", coll, vec![d], true)?;
    }
    Ok(())
}

fn create_user(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let username = match cmd.get_str("createUser") {
        Ok(u) => u.to_string(),
        Err(_) => return err_code_name(14, "TypeMismatch", "createUser requires username"),
    };
    let pwd = match cmd.get_str("pwd") {
        Ok(p) => p.to_string(),
        Err(_) => return err_code_name(14, "TypeMismatch", "createUser requires pwd"),
    };
    let target_db = cmd.get_str("$db").unwrap_or(db).to_string();
    if storage.user_doc(&target_db, &username).is_some() {
        return err_code_name(51003, "Location51003", &format!("User \"{}@{}\" already exists", username, target_db));
    }
    let roles = parse_roles(cmd.get("roles"), &target_db);
    let mut user_doc = auth::make_user_doc(&username, &target_db, &pwd, roles_to_docs(&roles));
    if let Some(cd) = cmd.get("customData") {
        user_doc.insert("customData", cd.clone());
    }
    match storage.insert(None, "admin", "system.users", vec![user_doc], true) {
        Ok(out) => {
            if let Some((_, e)) = out.errors.into_iter().next() {
                storage_err(e)
            } else {
                ok_doc()
            }
        }
        Err(e) => storage_err(e),
    }
}

fn update_user(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let username = cmd.get_str("updateUser").unwrap_or("").to_string();
    let target_db = cmd.get_str("$db").unwrap_or(db).to_string();
    let Some(existing) = storage.user_doc(&target_db, &username) else {
        return err_code_name(11, "UserNotFound", &format!("User '{}@{}' not found", username, target_db));
    };
    let old_id = existing.get("_id").cloned().unwrap_or(Bson::Null);
    let mut new_doc = existing.clone();
    if let Ok(pwd) = cmd.get_str("pwd") {
        let fresh = auth::make_user_doc(&username, &target_db, pwd, roles_to_docs(&roles_of_user_doc(&existing, &target_db)));
        if let Some(creds) = fresh.get("credentials") {
            new_doc.insert("credentials", creds.clone());
        }
    }
    if cmd.contains_key("roles") {
        let roles = parse_roles(cmd.get("roles"), &target_db);
        new_doc.insert("roles", Bson::Array(roles_to_docs(&roles).into_iter().map(Bson::Document).collect()));
    }
    if let Some(cd) = cmd.get("customData") {
        new_doc.insert("customData", cd.clone());
    }
    match replace_admin_doc(storage, "system.users", &old_id, new_doc) {
        Ok(_) => ok_doc(),
        Err(e) => storage_err(e),
    }
}

fn drop_user(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let username = cmd.get_str("dropUser").unwrap_or("");
    let target_db = cmd.get_str("$db").unwrap_or(db);
    if storage.user_doc(target_db, username).is_none() {
        return err_code_name(11, "UserNotFound", &format!("User '{}@{}' not found", username, target_db));
    }
    let _ = storage.delete(None, "admin", "system.users", &doc! { "user": username, "db": target_db }, Some(1));
    ok_doc()
}

fn public_user_doc(d: &Document) -> Document {
    let mut out = Document::new();
    for k in ["_id", "userId", "user", "db", "customData"] {
        if let Some(v) = d.get(k) {
            out.insert(k, v.clone());
        }
    }
    out.insert("mechanisms", Bson::Array(vec![Bson::String("SCRAM-SHA-256".to_string())]));
    let mut roles: Vec<Bson> = Vec::new();
    if let Ok(arr) = d.get_array("roles") {
        for r in arr {
            match r {
                Bson::String(s) => {
                    let default_db = d.get_str("db").unwrap_or("admin");
                    roles.push(Bson::Document(doc! { "role": s.clone(), "db": default_db }));
                }
                Bson::Document(rd) => roles.push(Bson::Document(rd.clone())),
                _ => {}
            }
        }
    }
    out.insert("roles", Bson::Array(roles));
    out
}

fn users_info(cmd: &Document, db: &str, storage: &Storage, conn: &ConnState) -> Document {
    let target_db = cmd.get_str("$db").unwrap_or(db).to_string();
    let arg = cmd.get("usersInfo");
    let mut queries: Vec<(String, Option<String>)> = Vec::new();
    match arg {
        None | Some(Bson::Int32(1)) | Some(Bson::Int64(1)) | Some(Bson::Double(_)) => {
            queries.push((target_db.clone(), None));
        }
        Some(Bson::String(u)) => queries.push((target_db.clone(), Some(u.clone()))),
        Some(Bson::Document(d)) => {
            let udb = d.get_str("db").unwrap_or(&target_db).to_string();
            queries.push((udb, d.get_str("user").ok().map(|s| s.to_string())));
        }
        Some(Bson::Array(arr)) => {
            for item in arr {
                match item {
                    Bson::String(u) => queries.push((target_db.clone(), Some(u.clone()))),
                    Bson::Document(d) => {
                        let udb = d.get_str("db").unwrap_or(&target_db).to_string();
                        queries.push((udb, d.get_str("user").ok().map(|s| s.to_string())));
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    let mut users: Vec<Bson> = Vec::new();
    let mut seen: Vec<Document> = Vec::new();
    for (qdb, quser) in queries {
        let allowed_all = match &conn.auth {
            None => true,
            Some(ctx) => !storage.users_exist() || ctx_has(storage, ctx, Need::UserAdmin, &qdb),
        };
        let mut candidates: Vec<Document> = Vec::new();
        if allowed_all {
            if let Ok(v) = storage.find(None, "admin", "system.users", &doc! { "db": qdb.clone() }, None, None, None, None) {
                candidates = v;
            }
        } else if let Some(ctx) = &conn.auth {
            if ctx.db == qdb {
                if let Some(d) = storage.user_doc(&qdb, &ctx.user) {
                    candidates = vec![d];
                }
            }
        }
        for d in candidates {
            if let Some(ref qu) = quser {
                if d.get_str("user") != Ok(qu.as_str()) {
                    continue;
                }
            }
            let pubdoc = public_user_doc(&d);
            if !seen.contains(&pubdoc) {
                seen.push(pubdoc.clone());
                users.push(Bson::Document(pubdoc));
            }
        }
    }
    doc! { "users": Bson::Array(users), "ok": 1.0 }
}

fn current_db(cmd: &Document, db: &str) -> String {
    cmd.get_str("$db").unwrap_or(db).to_string()
}

fn create_role(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let role = match cmd.get_str("createRole") {
        Ok(r) => r.to_string(),
        Err(_) => return err_code_name(14, "TypeMismatch", "createRole requires a role name"),
    };
    let target_db = current_db(cmd, db);
    if storage.role_doc(&target_db, &role).is_some() {
        return err_code_name(51002, "Location51002", &format!("Role \"{}@{}\" already exists", role, target_db));
    }
    let privileges = cmd.get_array("privileges").cloned().unwrap_or_default();
    let roles = parse_roles(cmd.get("roles"), &target_db);
    let doc = doc! {
        "_id": format!("{}.{}", target_db, role),
        "role": role,
        "db": target_db,
        "privileges": Bson::Array(privileges),
        "roles": Bson::Array(roles_to_docs(&roles).into_iter().map(Bson::Document).collect()),
    };
    match storage.insert(None, "admin", "system.roles", vec![doc], true) {
        Ok(_) => ok_doc(),
        Err(e) => storage_err(e),
    }
}

fn drop_role(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let role = cmd.get_str("dropRole").unwrap_or("");
    let target_db = current_db(cmd, db);
    if storage.role_doc(&target_db, role).is_none() {
        return err_code_name(31, "RoleNotFound", &format!("Role '{}@{}' not found", role, target_db));
    }
    let _ = storage.delete(None, "admin", "system.roles", &doc! { "role": role, "db": target_db }, Some(1));
    ok_doc()
}

fn update_role(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let role = cmd.get_str("updateRole").unwrap_or("").to_string();
    let target_db = current_db(cmd, db);
    let Some(existing) = storage.role_doc(&target_db, &role) else {
        return err_code_name(31, "RoleNotFound", &format!("Role '{}@{}' not found", role, target_db));
    };
    let old_id = existing.get("_id").cloned().unwrap_or(Bson::Null);
    let mut new_doc = existing.clone();
    if let Ok(privs) = cmd.get_array("privileges") {
        new_doc.insert("privileges", Bson::Array(privs.clone()));
    }
    if cmd.contains_key("roles") {
        let roles = parse_roles(cmd.get("roles"), &target_db);
        new_doc.insert("roles", Bson::Array(roles_to_docs(&roles).into_iter().map(Bson::Document).collect()));
    }
    match replace_admin_doc(storage, "system.roles", &old_id, new_doc) {
        Ok(_) => ok_doc(),
        Err(e) => storage_err(e),
    }
}

fn public_role_doc(d: &Document, show_privileges: bool, show_inherited: bool) -> Document {
    let mut out = doc! {
        "role": d.get_str("role").unwrap_or(""),
        "db": d.get_str("db").unwrap_or(""),
        "isBuiltin": false
    };
    if show_privileges {
        out.insert("privileges", d.get("privileges").cloned().unwrap_or(Bson::Array(vec![])));
    }
    out.insert("roles", d.get("roles").cloned().unwrap_or(Bson::Array(vec![])));
    if show_inherited {
        out.insert("inheritedRoles", d.get("roles").cloned().unwrap_or(Bson::Array(vec![])));
        out.insert("inheritedPrivileges", d.get("privileges").cloned().unwrap_or(Bson::Array(vec![])));
    }
    out
}

fn builtin_role_doc(role: &str, db: &str) -> Option<Document> {
    let valid = match db {
        "admin" => matches!(
            role,
            "root" | "readAnyDatabase" | "readWriteAnyDatabase" | "dbAdminAnyDatabase" | "userAdminAnyDatabase"
                | "clusterAdmin" | "clusterManager" | "clusterMonitor" | "hostManager" | "backup" | "restore"
        ),
        _ => matches!(role, "read" | "readWrite" | "dbAdmin" | "dbOwner" | "userAdmin" | "backup" | "restore"),
    };
    if valid {
        Some(doc! {
            "role": role, "db": db, "isBuiltin": true, "privileges": [], "roles": [],
            "inheritedRoles": [], "inheritedPrivileges": []
        })
    } else {
        None
    }
}

fn roles_info(cmd: &Document, db: &str, storage: &Storage) -> Document {
    let target_db = current_db(cmd, db);
    let show_privileges = cmd.get_bool("showPrivileges").unwrap_or(false);
    let show_inherited = cmd.get_bool("showInheritedPrivileges").unwrap_or(false);
    let arg = cmd.get("rolesInfo");
    let mut queries: Vec<(String, Option<String>)> = Vec::new();
    match arg {
        None | Some(Bson::Int32(1)) | Some(Bson::Int64(1)) => queries.push((target_db.clone(), None)),
        Some(Bson::String(r)) => queries.push((target_db.clone(), Some(r.clone()))),
        Some(Bson::Document(d)) => {
            let rdb = d.get_str("db").unwrap_or(&target_db).to_string();
            queries.push((rdb, d.get_str("role").ok().map(|s| s.to_string())));
        }
        Some(Bson::Array(arr)) => {
            for item in arr {
                match item {
                    Bson::String(r) => queries.push((target_db.clone(), Some(r.clone()))),
                    Bson::Document(d) => {
                        let rdb = d.get_str("db").unwrap_or(&target_db).to_string();
                        queries.push((rdb, d.get_str("role").ok().map(|s| s.to_string())));
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    let mut roles: Vec<Bson> = Vec::new();
    for (rdb, rname) in queries {
        match rname {
            Some(name) => {
                if let Some(d) = storage.role_doc(&rdb, &name) {
                    roles.push(Bson::Document(public_role_doc(&d, show_privileges, show_inherited)));
                } else if let Some(d) = builtin_role_doc(&name, &rdb) {
                    roles.push(Bson::Document(d));
                }
            }
            None => {
                if let Ok(docs) = storage.find(None, "admin", "system.roles", &doc! { "db": rdb.clone() }, None, None, None, None) {
                    for d in docs {
                        roles.push(Bson::Document(public_role_doc(&d, show_privileges, show_inherited)));
                    }
                }
                for r in ["read", "readWrite", "dbAdmin", "dbOwner", "userAdmin"] {
                    if let Some(d) = builtin_role_doc(r, &rdb) {
                        roles.push(Bson::Document(d));
                    }
                }
            }
        }
    }
    doc! { "roles": Bson::Array(roles), "ok": 1.0 }
}

fn grant_roles_to_user(cmd: &Document, db: &str, storage: &Storage, grant: bool) -> Document {
    let cname = if grant { "grantRolesToUser" } else { "revokeRolesFromUser" };
    let username = cmd.get_str(cname).unwrap_or("").to_string();
    let target_db = current_db(cmd, db);
    let Some(existing) = storage.user_doc(&target_db, &username) else {
        return err_code_name(11, "UserNotFound", &format!("User '{}@{}' not found", username, target_db));
    };
    let old_id = existing.get("_id").cloned().unwrap_or(Bson::Null);
    let requested = parse_roles(cmd.get("roles"), &target_db);
    let mut current = roles_of_user_doc(&existing, &target_db);
    if grant {
        for r in requested {
            if !current.contains(&r) {
                current.push(r);
            }
        }
    } else {
        current.retain(|r| !requested.contains(r));
    }
    let mut new_doc = existing.clone();
    new_doc.insert("roles", Bson::Array(roles_to_docs(&current).into_iter().map(Bson::Document).collect()));
    match replace_admin_doc(storage, "system.users", &old_id, new_doc) {
        Ok(_) => ok_doc(),
        Err(e) => storage_err(e),
    }
}

fn grant_privileges_to_role(cmd: &Document, db: &str, storage: &Storage, grant: bool) -> Document {
    let cname = if grant { "grantPrivilegesToRole" } else { "revokePrivilegesFromRole" };
    let role = cmd.get_str(cname).unwrap_or("").to_string();
    let target_db = current_db(cmd, db);
    let Some(existing) = storage.role_doc(&target_db, &role) else {
        return err_code_name(31, "RoleNotFound", &format!("Role '{}@{}' not found", role, target_db));
    };
    let old_id = existing.get("_id").cloned().unwrap_or(Bson::Null);
    let requested: Vec<Document> = cmd
        .get_array("privileges")
        .map(|a| a.iter().filter_map(|v| v.as_document().cloned()).collect())
        .unwrap_or_default();
    let mut current: Vec<Document> = existing
        .get_array("privileges")
        .map(|a| a.iter().filter_map(|v| v.as_document().cloned()).collect())
        .unwrap_or_default();
    if grant {
        for p in requested {
            if !current.contains(&p) {
                current.push(p);
            }
        }
    } else {
        current.retain(|p| !requested.contains(p));
    }
    let mut new_doc = existing.clone();
    new_doc.insert("privileges", Bson::Array(current.into_iter().map(Bson::Document).collect()));
    match replace_admin_doc(storage, "system.roles", &old_id, new_doc) {
        Ok(_) => ok_doc(),
        Err(e) => storage_err(e),
    }
}

// ---------------------------------------------------------------------------
// Sessions and transactions
// ---------------------------------------------------------------------------

fn start_session() -> Document {
    let mut id_bytes = [0u8; 16];
    auth::fill_random(&mut id_bytes);
    let uuid = Bson::Binary(bson::Binary {
        subtype: bson::spec::BinarySubtype::Uuid,
        bytes: id_bytes.to_vec(),
    });
    doc! {
        "id": { "id": uuid },
        "timeoutMinutes": 30i32,
        "ok": 1.0
    }
}

fn commit_transaction(cmd: &Document, storage: &Storage) -> Document {
    let Some(key) = lsid_key(cmd) else {
        return err_code_name(251, "NoSuchTransaction", "no transaction started for this session");
    };
    let sess = txn_sessions().lock().unwrap().remove(&key);
    let Some(sess) = sess else {
        return err_code_name(251, "NoSuchTransaction", "no transaction started for this session");
    };
    match storage.commit_txn(sess.txn_id) {
        Ok(_) => ok_doc(),
        Err(e) => {
            let mut d = storage_err(e);
            if d.get_i32("code").unwrap_or(0) == 112 {
                d.insert("errorLabels", Bson::Array(vec![Bson::String("TransientTransactionError".to_string())]));
            }
            d
        }
    }
}

fn abort_transaction(cmd: &Document, storage: &Storage) -> Document {
    let Some(key) = lsid_key(cmd) else {
        return ok_doc();
    };
    let sess = txn_sessions().lock().unwrap().remove(&key);
    if let Some(sess) = sess {
        storage.abort_txn(sess.txn_id);
        doc! { "ok": 1.0 }
    } else {
        // Aborting an already-aborted/unknown transaction is tolerated by drivers.
        doc! { "ok": 1.0 }
    }
}
