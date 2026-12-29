use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use bson::{doc, Bson, Document};
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

type HmacSha256 = Hmac<Sha256>;

/// Per-connection authentication context.
#[derive(Clone, Debug)]
pub struct AuthCtx {
    pub user: String,
    pub db: String,
    pub roles: Vec<(String, String)>,
}

/// Per-connection state (authentication, etc.).
#[derive(Clone, Debug, Default)]
pub struct ConnState {
    pub auth: Option<AuthCtx>,
}

impl ConnState {
    pub fn new() -> Self {
        Self { auth: None }
    }
}

#[derive(Clone, Debug)]
pub struct StoredUser {
    pub username: String,
    pub db: String,
    pub salt: Vec<u8>,
    pub iterations: u32,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct SaslConversation {
    pub username: String,
    pub db: String,
    pub client_nonce: String,
    pub server_nonce: String,
    pub server_first: String,
    pub client_first_bare: String,
}

static CONVERSATIONS: OnceLock<Mutex<HashMap<i64, SaslConversation>>> = OnceLock::new();
static NEXT_CONV_ID: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(1);

fn convs() -> &'static Mutex<HashMap<i64, SaslConversation>> {
    CONVERSATIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn fill_random(buf: &mut [u8]) {
    if getrandom::fill(buf).is_err() {
        // Extremely unlikely fallback: time-seeded xorshift, never panics.
        let mut state = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e3779b97f4a7c15)
            | 1;
        for b in buf.iter_mut() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *b = state as u8;
        }
    }
}

pub fn pbkdf2_password(password: &str, salt: &[u8], iterations: u32) -> Vec<u8> {
    let mut out = [0u8; 32];
    pbkdf2_hmac::<Sha256>(password.as_bytes(), salt, iterations, &mut out);
    out.to_vec()
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).expect("hmac key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256(data: &[u8]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().to_vec()
}

fn xor_bytes(a: &[u8], b: &[u8]) -> Vec<u8> {
    a.iter().zip(b.iter()).map(|(x, y)| x ^ y).collect()
}

pub fn make_user_doc(username: &str, db: &str, password: &str, roles: Vec<Document>) -> Document {
    let mut salt = [0u8; 16];
    fill_random(&mut salt);
    let iterations: u32 = 150_000;
    let salted = pbkdf2_password(password, &salt, iterations);
    let client_key = hmac(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let server_key = hmac(&salted, b"Server Key");

    doc! {
        "_id": format!("{}.{}", db, username),
        "user": username,
        "db": db,
        "credentials": {
            "SCRAM-SHA-256": {
                "iterationCount": iterations as i32,
                "salt": B64.encode(salt),
                "storedKey": B64.encode(stored_key),
                "serverKey": B64.encode(server_key)
            }
        },
        "roles": Bson::Array(roles.into_iter().map(Bson::Document).collect())
    }
}

pub fn conversation_user(conv_id: i64) -> Option<(String, String)> {
    let guard = convs().lock().unwrap();
    guard.get(&conv_id).map(|c| (c.username.clone(), c.db.clone()))
}

pub fn user_from_doc(doc: &Document) -> Option<StoredUser> {
    let username = doc.get_str("user").ok()?.to_string();
    let db = doc.get_str("db").ok()?.to_string();
    let creds = doc.get_document("credentials").ok()?;
    let scram = creds.get_document("SCRAM-SHA-256").ok()?;
    let iterations = scram.get_i32("iterationCount").ok()? as u32;
    let salt = B64.decode(scram.get_str("salt").ok()?).ok()?;
    let stored_key = B64.decode(scram.get_str("storedKey").ok()?).ok()?;
    let server_key = B64.decode(scram.get_str("serverKey").ok()?).ok()?;
    Some(StoredUser { username, db, salt, iterations, stored_key, server_key })
}

fn parse_kv(payload: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for part in payload.split(',') {
        if let Some((k, v)) = part.split_once('=') {
            out.insert(k.to_string(), v.to_string());
        }
    }
    out
}

pub fn sasl_start(db: &str, payload_bytes: &[u8]) -> Result<Document, String> {
    let payload = String::from_utf8(payload_bytes.to_vec()).map_err(|_| "invalid payload utf8")?;
    // client-first-message: gs2-header "," client-first-bare
    // e.g. "n,,n=user,r=nonce"
    let parts: Vec<&str> = payload.splitn(3, ',').collect();
    if parts.len() < 3 {
        return Err("bad client-first-message".into());
    }
    let client_first_bare = parts[2].to_string();
    let kv = parse_kv(&client_first_bare);
    let username = kv.get("n").cloned().unwrap_or_default();
    let client_nonce = kv.get("r").cloned().unwrap_or_default();

    let mut server_nonce_extra = [0u8; 18];
    fill_random(&mut server_nonce_extra);
    let server_nonce = format!("{}{}", client_nonce, B64.encode(server_nonce_extra));

    // We don't know the user yet here; salt/iters will be filled when we look up user.
    // Return a placeholder; command handler will fill in.
    let conv_id = NEXT_CONV_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let conv = SaslConversation {
        username: username.clone(),
        db: db.to_string(),
        client_nonce,
        server_nonce: server_nonce.clone(),
        server_first: String::new(), // filled by handler
        client_first_bare,
    };
    convs().lock().unwrap().insert(conv_id, conv);

    // The handler will build the real server-first-message after looking up the user.
    Ok(doc! {
        "__conv_id": conv_id,
        "__username": username,
        "__server_nonce": server_nonce,
        "ok": 1.0
    })
}

pub fn build_server_first(conv_id: i64, salt: &[u8], iterations: u32) -> Result<(String, Document), String> {
    let mut guard = convs().lock().unwrap();
    let conv = guard.get_mut(&conv_id).ok_or("conversation not found")?;
    let server_first = format!("r={},s={},i={}", conv.server_nonce, B64.encode(salt), iterations);
    conv.server_first = server_first.clone();
    let payload = B64.encode(server_first.as_bytes());
    Ok((payload.clone(), doc! {
        "conversationId": conv_id as i32,
        "done": false,
        "payload": Bson::Binary(bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: server_first.as_bytes().to_vec() }),
        "ok": 1.0
    }))
}

pub fn sasl_continue(conv_id: i64, payload_bytes: &[u8], user: &StoredUser) -> Result<Document, String> {
    let payload = String::from_utf8(payload_bytes.to_vec()).map_err(|_| "invalid payload utf8")?;
    let kv = parse_kv(&payload);
    let proof_b64 = kv.get("p").cloned().unwrap_or_default();
    let channel_binding = kv.get("c").cloned().unwrap_or_default();
    let nonce = kv.get("r").cloned().unwrap_or_default();

    let guard = convs().lock().unwrap();
    let conv = guard.get(&conv_id).ok_or("conversation not found")?.clone();
    drop(guard);

    if nonce != conv.server_nonce {
        return Err("nonce mismatch".into());
    }

    // client-final-without-proof
    let client_final_wo_proof = format!("c={},r={}", channel_binding, nonce);
    let auth_message = format!("{},{},{}", conv.client_first_bare, conv.server_first, client_final_wo_proof);

    let client_signature = hmac(&user.stored_key, auth_message.as_bytes());
    let proof = xor_bytes(&B64.decode(proof_b64).map_err(|_| "bad proof")?, &client_signature);
    // proof is ClientKey
    let stored_key = sha256(&proof);
    if stored_key != user.stored_key {
        return Err("authentication failed".into());
    }

    let server_signature = hmac(&user.server_key, auth_message.as_bytes());
    let server_final = format!("v={}", B64.encode(server_signature));

    // cleanup
    convs().lock().unwrap().remove(&conv_id);

    Ok(doc! {
        "conversationId": conv_id as i32,
        "done": true,
        "payload": Bson::Binary(bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: server_final.as_bytes().to_vec() }),
        "ok": 1.0
    })
}
