//! S3-compatible remote backend (Cloudflare R2, NAS MinIO, AWS S3) for
//! [`super::engine::sync`].
//!
//! Object layout under `<prefix>/`:
//! - `blobs/<sha>` — immutable content-addressed blobs (git blob SHA-1)
//! - `commits/<commit_sha>.json` — immutable commit manifest (parent + tree)
//! - `refs/<branch>.json` — branch head pointer updated with optimistic
//!   concurrency (`If-Match` / `If-None-Match: *`)
//!
//! Also provides:
//! - [`SafeFolder`]: wraps [`super::engine::Dir`] to snapshot `.sqlite` files
//!   online via `VACUUM INTO` before upload, preventing half-committed uploads.
//! - [`SmartMerger`]: wraps [`super::engine::DocMerger`] with 3-way field-level
//!   JSON merging for `.quiet/index.json` and per-device metadata files.

use super::engine::{Dir, DocMerger, Folder, KeepBoth, Local, Merged, Merger};
use super::{blob_sha, Change, Entry, Error, Http, Request, Response, Result, Sha, Status, SyncRemote};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::PathBuf;

// ------------------------------------------------------------------ config

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct S3Config {
    /// Base URL, e.g. `https://<account>.r2.cloudflarestorage.com` or `http://192.168.1.10:9000`.
    pub endpoint: String,
    pub bucket: String,
    /// Region name, e.g. `auto` (Cloudflare R2) or `us-east-1` (MinIO).
    pub region: String,
    /// Optional key prefix inside the bucket, e.g. `quiet-md`.
    pub prefix: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    /// Use path-style URLs (`endpoint/bucket/key`). Recommended for R2 & MinIO.
    pub path_style: bool,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            bucket: String::new(),
            region: "auto".to_string(),
            prefix: "quiet-md".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            path_style: true,
        }
    }
}

impl fmt::Debug for S3Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("prefix", &self.prefix)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &if self.secret_access_key.is_empty() { "" } else { "***" })
            .field("path_style", &self.path_style)
            .finish()
    }
}

impl S3Config {
    pub fn validate(&self) -> Result<()> {
        let ep = self.endpoint.trim();
        if ep.is_empty() || (!ep.starts_with("https://") && !ep.starts_with("http://")) {
            return Err(Error::Other("invalid S3 endpoint (must start with https:// or http://)".into()));
        }
        if self.bucket.trim().is_empty() {
            return Err(Error::Other("S3 bucket name is required".into()));
        }
        if self.access_key_id.trim().is_empty() || self.secret_access_key.trim().is_empty() {
            return Err(Error::Auth("S3 access key and secret key are required".into()));
        }
        Ok(())
    }

    fn effective_region(&self) -> &str {
        let r = self.region.trim();
        if r.is_empty() { "auto" } else { r }
    }

    fn key(&self, rel: &str) -> String {
        let p = self.prefix.trim().trim_matches('/');
        let rel = rel.trim_start_matches('/');
        if p.is_empty() { rel.to_string() } else { format!("{p}/{rel}") }
    }

    /// Returns `(full_url, host_header, canonical_uri)`.
    fn target(&self, key: Option<&str>, query: &[(&str, &str)]) -> Result<(String, String, String)> {
        let ep = self.endpoint.trim().trim_end_matches('/');
        let (scheme, rest) = ep
            .split_once("://")
            .ok_or_else(|| Error::Other("invalid S3 endpoint".into()))?;
        let (raw_host, base_path) = match rest.split_once('/') {
            Some((h, p)) => (h, p.trim_end_matches('/')),
            None => (rest, ""),
        };
        let bucket = self.bucket.trim();
        let (host, path_parts): (String, Vec<String>) = if self.path_style {
            let mut parts = Vec::new();
            if !base_path.is_empty() {
                parts.extend(base_path.split('/').filter(|s| !s.is_empty()).map(str::to_string));
            }
            parts.push(bucket.to_string());
            if let Some(k) = key {
                parts.extend(k.split('/').filter(|s| !s.is_empty()).map(str::to_string));
            }
            (raw_host.to_string(), parts)
        } else {
            let mut parts = Vec::new();
            if !base_path.is_empty() {
                parts.extend(base_path.split('/').filter(|s| !s.is_empty()).map(str::to_string));
            }
            if let Some(k) = key {
                parts.extend(k.split('/').filter(|s| !s.is_empty()).map(str::to_string));
            }
            (format!("{bucket}.{raw_host}"), parts)
        };

        let canonical_uri = if path_parts.is_empty() {
            "/".to_string()
        } else {
            format!(
                "/{}",
                path_parts
                    .iter()
                    .map(|seg| percent_encode(seg))
                    .collect::<Vec<_>>()
                    .join("/")
            )
        };

        let mut qs = query
            .iter()
            .map(|(k, v)| (percent_encode(k), percent_encode(v)))
            .collect::<Vec<_>>();
        qs.sort();
        let query_str = qs
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");

        let url = if query_str.is_empty() {
            format!("{scheme}://{host}{canonical_uri}")
        } else {
            format!("{scheme}://{host}{canonical_uri}?{query_str}")
        };
        Ok((url, host, canonical_uri))
    }
}

// ------------------------------------------------------------------ remote

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RefDoc {
    head: Sha,
    updated_at: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CommitDoc {
    parent: Option<Sha>,
    message: String,
    timestamp: u64,
    tree: Vec<TreeItem>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct TreeItem {
    path: String,
    sha: Sha,
    size: u64,
}

pub struct S3Remote<H: Http> {
    pub config: S3Config,
    http: H,
}

impl<H: Http> S3Remote<H> {
    pub fn new(config: S3Config, http: H) -> Self {
        Self { config, http }
    }

    /// Verify bucket reachability and credentials with a lightweight ListObjectsV2 call.
    pub fn test_connection(&self) -> Result<()> {
        self.config.validate()?;
        let resp = self.send("GET", None, &[("list-type", "2"), ("max-keys", "1")], &[], None)?;
        check_status(&resp, "bucket")
    }

    fn send(
        &self,
        method: &str,
        rel_key: Option<&str>,
        query: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        body: Option<Vec<u8>>,
    ) -> Result<Response> {
        self.config.validate()?;
        let full_key = rel_key.map(|k| self.config.key(k));
        let (url, host, canonical_uri) = self.config.target(full_key.as_deref(), query)?;
        let payload = body.as_deref().unwrap_or(&[]);
        let now = unix_now();
        let headers = sign_v4(
            method,
            &host,
            &canonical_uri,
            query,
            extra_headers,
            payload,
            &self.config.access_key_id,
            &self.config.secret_access_key,
            self.config.effective_region(),
            now,
        );
        self.http.send(Request {
            method: method.to_string(),
            url,
            headers,
            body,
        })
    }

    fn get_object(&self, rel_key: &str) -> Result<Option<(Vec<u8>, Option<String>)>> {
        let resp = self.send("GET", Some(rel_key), &[], &[], None)?;
        if resp.status == 404 {
            return Ok(None);
        }
        check_status(&resp, rel_key)?;
        let etag = resp.header("etag").map(str::to_string);
        Ok(Some((resp.body, etag)))
    }

    fn put_object(&self, rel_key: &str, body: Vec<u8>, content_type: &str, extra: &[(&str, &str)]) -> Result<()> {
        let mut headers = Vec::with_capacity(extra.len() + 1);
        headers.push(("content-type", content_type));
        headers.extend_from_slice(extra);
        let resp = self.send("PUT", Some(rel_key), &[], &headers, Some(body))?;
        if resp.status == 412 || resp.status == 409 {
            return Err(Error::Rejected);
        }
        check_status(&resp, rel_key)
    }

    fn read_ref(&self, branch: &str) -> Result<Option<(RefDoc, Option<String>)>> {
        let key = ref_key(branch);
        let Some((bytes, etag)) = self.get_object(&key)? else {
            return Ok(None);
        };
        let doc: RefDoc = serde_json::from_slice(&bytes)
            .map_err(|e| Error::Other(format!("invalid ref {key}: {e}")))?;
        Ok(Some((doc, etag)))
    }

    fn read_commit(&self, commit: &str) -> Result<CommitDoc> {
        let key = format!("commits/{commit}.json");
        let (bytes, _) = self
            .get_object(&key)?
            .ok_or_else(|| Error::NotFound(format!("commit {commit}")))?;
        serde_json::from_slice(&bytes)
            .map_err(|e| Error::Other(format!("invalid commit {commit}: {e}")))
    }
}

impl<H: Http> SyncRemote for S3Remote<H> {
    fn head(&self, branch: &str) -> Result<Option<Sha>> {
        Ok(self.read_ref(branch)?.map(|(r, _)| r.head))
    }

    fn changed(&self, from: &str, to: &str) -> Result<Vec<Change>> {
        let old_tree: HashMap<String, Sha> = self
            .read_commit(from)?
            .tree
            .into_iter()
            .map(|e| (e.path, e.sha))
            .collect();
        let new_tree: BTreeMap<String, Sha> = self
            .read_commit(to)?
            .tree
            .into_iter()
            .map(|e| (e.path, e.sha))
            .collect();

        let mut changes = Vec::new();
        for (path, new_sha) in &new_tree {
            match old_tree.get(path) {
                None => changes.push(Change {
                    path: path.clone(),
                    status: Status::Added,
                    sha: Some(new_sha.clone()),
                    previous: None,
                }),
                Some(old_sha) if old_sha != new_sha => changes.push(Change {
                    path: path.clone(),
                    status: Status::Modified,
                    sha: Some(new_sha.clone()),
                    previous: None,
                }),
                _ => {}
            }
        }
        for path in old_tree.keys() {
            if !new_tree.contains_key(path) {
                changes.push(Change {
                    path: path.clone(),
                    status: Status::Removed,
                    sha: None,
                    previous: None,
                });
            }
        }
        Ok(changes)
    }

    fn tree(&self, commit: &str) -> Result<Vec<Entry>> {
        let doc = self.read_commit(commit)?;
        Ok(doc
            .tree
            .into_iter()
            .map(|t| Entry { path: t.path, sha: t.sha, size: t.size })
            .collect())
    }

    fn blob(&self, sha: &str) -> Result<Vec<u8>> {
        let key = format!("blobs/{sha}");
        let (bytes, _) = self
            .get_object(&key)?
            .ok_or_else(|| Error::NotFound(format!("blob {sha}")))?;
        Ok(bytes)
    }

    fn snapshot(&self, commit: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let entries = self.tree(commit)?;
        let mut out = Vec::with_capacity(entries.len());
        let mut cache: HashMap<Sha, Vec<u8>> = HashMap::new();
        for e in entries {
            let bytes = match cache.get(&e.sha) {
                Some(b) => b.clone(),
                None => {
                    let b = self.blob(&e.sha)?;
                    cache.insert(e.sha, b.clone());
                    b
                }
            };
            out.push((e.path, bytes));
        }
        Ok(out)
    }

    fn commit(
        &self,
        branch: &str,
        parent: Option<&str>,
        changes: &[(String, Option<Vec<u8>>)],
        message: &str,
    ) -> Result<Sha> {
        let current = self.read_ref(branch)?;
        let (cur_head, cur_etag) = match current {
            Some((r, etag)) => (Some(r.head), etag),
            None => (None, None),
        };
        if cur_head.as_deref() != parent {
            return Err(Error::Rejected);
        }

        let mut tree: BTreeMap<String, (Sha, u64)> = match parent {
            Some(p) => self
                .read_commit(p)?
                .tree
                .into_iter()
                .map(|e| (e.path, (e.sha, e.size)))
                .collect(),
            None => BTreeMap::new(),
        };
        let mut existing_shas: std::collections::HashSet<Sha> =
            tree.values().map(|(s, _)| s.clone()).collect();

        for (path, content) in changes {
            match content {
                Some(bytes) => {
                    let sha = blob_sha(bytes);
                    if existing_shas.insert(sha.clone()) {
                        self.put_object(
                            &format!("blobs/{sha}"),
                            bytes.clone(),
                            "application/octet-stream",
                            &[],
                        )?;
                    }
                    tree.insert(path.clone(), (sha, bytes.len() as u64));
                }
                None => {
                    tree.remove(path);
                }
            }
        }

        let now = unix_now();
        let commit_doc = CommitDoc {
            parent: parent.map(str::to_string),
            message: message.to_string(),
            timestamp: now,
            tree: tree
                .into_iter()
                .map(|(path, (sha, size))| TreeItem { path, sha, size })
                .collect(),
        };
        let commit_bytes = serde_json::to_vec(&commit_doc)
            .map_err(|e| Error::Other(format!("encode commit: {e}")))?;
        let commit_sha = blob_sha(&commit_bytes);
        self.put_object(
            &format!("commits/{commit_sha}.json"),
            commit_bytes,
            "application/json",
            &[],
        )?;

        let ref_doc = RefDoc { head: commit_sha.clone(), updated_at: now };
        let ref_bytes = serde_json::to_vec(&ref_doc)
            .map_err(|e| Error::Other(format!("encode ref: {e}")))?;
        let rk = ref_key(branch);
        if let Some(etag) = cur_etag.as_deref() {
            match self.put_object(&rk, ref_bytes.clone(), "application/json", &[("if-match", etag)]) {
                Ok(()) => {}
                Err(Error::Other(msg)) if msg.contains("501") => {
                    self.put_object(&rk, ref_bytes, "application/json", &[])?;
                }
                Err(e) => return Err(e),
            }
        } else if parent.is_none() {
            match self.put_object(&rk, ref_bytes.clone(), "application/json", &[("if-none-match", "*")]) {
                Ok(()) => {}
                Err(Error::Other(msg)) if msg.contains("501") => {
                    self.put_object(&rk, ref_bytes, "application/json", &[])?;
                }
                Err(e) => return Err(e),
            }
        } else {
            self.put_object(&rk, ref_bytes, "application/json", &[])?;
        }

        Ok(commit_sha)
    }
}

fn ref_key(branch: &str) -> String {
    let safe: String = branch
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' })
        .collect();
    let name = if safe.is_empty() { "main" } else { safe.as_str() };
    format!("refs/{name}.json")
}

fn check_status(resp: &Response, what: &str) -> Result<()> {
    if (200..300).contains(&resp.status) {
        return Ok(());
    }
    let detail = extract_s3_error(&resp.body);
    match resp.status {
        401 | 403 => Err(Error::Auth(format!("S3 {what}: HTTP {} {detail}", resp.status))),
        404 => Err(Error::NotFound(format!("S3 {what}: {detail}"))),
        429 | 503 => Err(Error::RateLimited { reset: None }),
        code => Err(Error::Other(format!("S3 {what}: HTTP {code} {detail}"))),
    }
}

fn extract_s3_error(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    let pick = |tag: &str| -> Option<String> {
        let open = format!("<{tag}>");
        let close = format!("</{tag}>");
        let start = text.find(&open)? + open.len();
        let end = text[start..].find(&close)? + start;
        Some(text[start..end].trim().to_string())
    };
    match (pick("Code"), pick("Message")) {
        (Some(c), Some(m)) if !m.is_empty() => format!("{c}: {m}"),
        (Some(c), _) => c,
        (None, Some(m)) => m,
        (None, None) => text.chars().take(160).collect(),
    }
}

// -------------------------------------------------- safe SQLite snapshot folder

pub struct SafeFolder {
    inner: Dir,
}

impl SafeFolder {
    pub fn new(root: PathBuf) -> Self {
        Self { inner: Dir(root) }
    }
}

impl Folder for SafeFolder {
    fn list(&self) -> Result<Vec<Local>> {
        self.inner.list()
    }

    fn read(&self, path: &str) -> Result<Vec<u8>> {
        #[cfg(not(target_family = "wasm"))]
        if path.to_ascii_lowercase().ends_with(".sqlite") {
            if let Ok(bytes) = snapshot_sqlite(&self.inner.0.join(path)) {
                return Ok(bytes);
            }
        }
        self.inner.read(path)
    }

    fn write(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.inner.write(path, bytes)
    }

    fn remove(&self, path: &str) -> Result<()> {
        self.inner.remove(path)
    }

    fn exists(&self, path: &str) -> bool {
        self.inner.exists(path)
    }
}

#[cfg(not(target_family = "wasm"))]
fn snapshot_sqlite(path: &std::path::Path) -> std::result::Result<Vec<u8>, String> {
    use rusqlite::{Connection, OpenFlags};
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| e.to_string())?;
    let _ = conn.busy_timeout(std::time::Duration::from_secs(3));
    let tmp = crate::vfs::temp_dir().join(format!("quiet-snap-{}.sqlite", uuid::Uuid::new_v4()));
    let escaped = tmp.to_string_lossy().replace('\'', "''");
    let res = conn
        .execute_batch(&format!("VACUUM INTO '{escaped}';"))
        .and_then(|_| std::fs::read(&tmp).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e))));
    let _ = std::fs::remove_file(&tmp);
    res.map_err(|e| e.to_string())
}

// -------------------------------------------------- JSON + Doc smart merger

pub struct SmartMerger;

impl Merger for SmartMerger {
    fn mergeable(&self, path: &str) -> bool {
        DocMerger.mergeable(path) || is_mergeable_json(path)
    }

    fn merge(&self, path: &str, base: Option<&[u8]>, ours: &[u8], theirs: &[u8]) -> Merged {
        if is_mergeable_json(path) {
            if let Some(merged) = merge_json_bytes(base, ours, theirs) {
                return Merged::Clean(merged);
            }
            return KeepBoth.merge(path, base, ours, theirs);
        }
        DocMerger.merge(path, base, ours, theirs)
    }
}

fn is_mergeable_json(path: &str) -> bool {
    path == ".quiet/index.json" || (path.starts_with(".quiet/meta/") && path.ends_with(".json"))
}

fn merge_json_bytes(base: Option<&[u8]>, ours: &[u8], theirs: &[u8]) -> Option<Vec<u8>> {
    if ours == theirs {
        return Some(ours.to_vec());
    }
    let o: serde_json::Value = serde_json::from_slice(ours).ok()?;
    let t: serde_json::Value = serde_json::from_slice(theirs).ok()?;
    let b: Option<serde_json::Value> = base.and_then(|bytes| serde_json::from_slice(bytes).ok());
    let merged = merge_json_value(b.as_ref(), &o, &t);
    serde_json::to_vec_pretty(&merged).ok()
}

fn merge_json_value(
    base: Option<&serde_json::Value>,
    ours: &serde_json::Value,
    theirs: &serde_json::Value,
) -> serde_json::Value {
    use serde_json::Value;
    if ours == theirs {
        return ours.clone();
    }
    if base == Some(ours) {
        return theirs.clone();
    }
    if base == Some(theirs) {
        return ours.clone();
    }
    match (ours, theirs) {
        (Value::Object(om), Value::Object(tm)) => {
            let bm = base.and_then(Value::as_object);
            let mut out = serde_json::Map::new();
            let mut keys: std::collections::BTreeSet<&String> = om.keys().chain(tm.keys()).collect();
            if let Some(b) = bm {
                keys.extend(b.keys());
            }
            for k in keys {
                let bv = bm.and_then(|m| m.get(k));
                match (om.get(k), tm.get(k)) {
                    (Some(ov), Some(tv)) => {
                        out.insert(k.clone(), merge_json_value(bv, ov, tv));
                    }
                    (Some(ov), None) => {
                        if bv != Some(ov) {
                            out.insert(k.clone(), ov.clone());
                        }
                    }
                    (None, Some(tv)) => {
                        if bv != Some(tv) {
                            out.insert(k.clone(), tv.clone());
                        }
                    }
                    (None, None) => {}
                }
            }
            Value::Object(out)
        }
        _ => {
            if let (Some(om), Some(tm)) = (modified_ts(ours), modified_ts(theirs)) {
                if tm > om {
                    return theirs.clone();
                }
            }
            ours.clone()
        }
    }
}

fn modified_ts(v: &serde_json::Value) -> Option<u64> {
    v.get("modified").and_then(|m| m.as_u64())
}

// -------------------------------------------------- AWS SigV4 (pure Rust)

#[allow(clippy::too_many_arguments)]
fn sign_v4(
    method: &str,
    host: &str,
    canonical_uri: &str,
    query: &[(&str, &str)],
    extra_headers: &[(&str, &str)],
    payload: &[u8],
    access_key: &str,
    secret_key: &str,
    region: &str,
    unix_secs: u64,
) -> Vec<(String, String)> {
    let (amz_date, date_stamp) = format_amz_date(unix_secs);
    let payload_hash = hex_lower(&sha256(payload));

    let mut hdrs: BTreeMap<String, String> = BTreeMap::new();
    hdrs.insert("host".to_string(), host.trim().to_string());
    hdrs.insert("x-amz-content-sha256".to_string(), payload_hash.clone());
    hdrs.insert("x-amz-date".to_string(), amz_date.clone());
    for (k, v) in extra_headers {
        hdrs.insert(k.to_ascii_lowercase(), v.trim().to_string());
    }

    let mut qs = query
        .iter()
        .map(|(k, v)| (percent_encode(k), percent_encode(v)))
        .collect::<Vec<_>>();
    qs.sort();
    let canonical_query = qs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");

    let canonical_headers = hdrs
        .iter()
        .map(|(k, v)| format!("{k}:{v}\n"))
        .collect::<String>();
    let signed_headers = hdrs
        .keys()
        .cloned()
        .collect::<Vec<_>>()
        .join(";");

    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex_lower(&sha256(canonical_request.as_bytes()))
    );

    let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );

    let mut out: Vec<(String, String)> = Vec::new();
    for (k, v) in &hdrs {
        if k != "host" {
            out.push((k.clone(), v.clone()));
        }
    }
    out.push(("authorization".to_string(), auth));
    out
}

fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX_UPPER[(b >> 4) as usize] as char);
            out.push(HEX_UPPER[(b & 0x0f) as usize] as char);
        }
    }
    out
}

const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX_LOWER[(b >> 4) as usize] as char);
        s.push(HEX_LOWER[(b & 0x0f) as usize] as char);
    }
    s
}

fn unix_now() -> u64 {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn format_amz_date(unix_secs: u64) -> (String, String) {
    let days = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let h = rem / 3600;
    let m = (rem % 3600) / 60;
    let s = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let yr = if mo <= 2 { y + 1 } else { y };
    let date = format!("{yr:04}{mo:02}{d:02}");
    let full = format!("{date}T{h:02}{m:02}{s:02}Z");
    (full, date)
}

// -------------------------------------------------- pure-Rust SHA-256 & HMAC

const K256: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let bit_len = (data.len() as u64) * 8;
    let mut msg = Vec::with_capacity(data.len() + 72);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([chunk[4 * i], chunk[4 * i + 1], chunk[4 * i + 2], chunk[4 * i + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K256[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let digest = sha256(key);
        k_block[..32].copy_from_slice(&digest);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }
    let mut inner = Vec::with_capacity(64 + msg.len());
    inner.extend_from_slice(&ipad);
    inner.extend_from_slice(msg);
    let inner_hash = sha256(&inner);

    let mut outer = Vec::with_capacity(64 + 32);
    outer.extend_from_slice(&opad);
    outer.extend_from_slice(&inner_hash);
    sha256(&outer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote::engine::{sync, First, Options};
    use std::sync::{Arc, Mutex};

    #[test]
    fn sha256_and_hmac_vectors() {
        assert_eq!(
            hex_lower(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hex_lower(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            hex_lower(&hmac_sha256(b"key", b"The quick brown fox jumps over the lazy dog")),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
    }

    #[test]
    fn sigv4_signs_headers_and_date() {
        let (amz, day) = format_amz_date(1_369_353_600);
        assert_eq!(amz, "20130524T000000Z");
        assert_eq!(day, "20130524");

        let headers = sign_v4(
            "GET",
            "examplebucket.s3.amazonaws.com",
            "/test.txt",
            &[],
            &[],
            b"",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "us-east-1",
            1_369_353_600,
        );
        let auth = headers.iter().find(|(k, _)| k == "authorization").unwrap().1.as_str();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request"));
        assert!(auth.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date"));
    }

    #[derive(Clone, Default)]
    struct FakeS3Http {
        objects: Arc<Mutex<HashMap<String, (Vec<u8>, String)>>>,
        seq: Arc<Mutex<u64>>,
    }

    impl Http for FakeS3Http {
        fn send(&self, req: Request) -> Result<Response> {
            assert!(req.headers.iter().any(|(k, _)| k == "authorization"));
            let path = req.url.split("://").nth(1).unwrap_or("");
            let key = path.split_once('/').map(|(_, p)| p).unwrap_or("");
            let key = key.split('?').next().unwrap_or(key).to_string();
            let mut map = self.objects.lock().unwrap();
            match req.method.as_str() {
                "GET" if req.url.contains("list-type=2") => {
                    Ok(Response { status: 200, headers: vec![], body: b"<ListBucketResult/>".to_vec() })
                }
                "GET" => match map.get(&key) {
                    Some((b, etag)) => Ok(Response {
                        status: 200,
                        headers: vec![("etag".into(), etag.clone())],
                        body: b.clone(),
                    }),
                    None => Ok(Response { status: 404, headers: vec![], body: vec![] }),
                },
                "PUT" => {
                    let if_match = req.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("if-match")).map(|(_, v)| v.as_str());
                    let if_none = req.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("if-none-match")).map(|(_, v)| v.as_str());
                    if let Some(want) = if_match {
                        if map.get(&key).map(|(_, e)| e.as_str()) != Some(want) {
                            return Ok(Response { status: 412, headers: vec![], body: vec![] });
                        }
                    }
                    if if_none == Some("*") && map.contains_key(&key) {
                        return Ok(Response { status: 412, headers: vec![], body: vec![] });
                    }
                    let mut seq = self.seq.lock().unwrap();
                    *seq += 1;
                    let etag = format!("\"etag-{}\"", *seq);
                    map.insert(key, (req.body.unwrap_or_default(), etag.clone()));
                    Ok(Response { status: 200, headers: vec![("etag".into(), etag)], body: vec![] })
                }
                _ => Ok(Response { status: 405, headers: vec![], body: vec![] }),
            }
        }
    }

    #[test]
    fn s3_two_device_sync_and_three_way_merge() {
        let http = FakeS3Http::default();
        let cfg = S3Config {
            endpoint: "https://r2.example.com".into(),
            bucket: "notes".into(),
            region: "auto".into(),
            prefix: "vault".into(),
            access_key_id: "AK".into(),
            secret_access_key: "SK".into(),
            path_style: true,
        };
        let remote = S3Remote::new(cfg, http);
        remote.test_connection().unwrap();

        let root = crate::vfs::temp_dir().join(format!("quiet-s3-test-{}", uuid::Uuid::new_v4()));
        let dev_a = root.join("dev_a");
        let dev_b = root.join("dev_b");
        let state_a = root.join("state_a");
        let state_b = root.join("state_b");
        std::fs::create_dir_all(&dev_a).unwrap();
        std::fs::create_dir_all(&dev_b).unwrap();

        std::fs::write(dev_a.join("note.md"), "# Title\n\nline 1\n\nline 2\n").unwrap();
        std::fs::write(dev_a.join("board.excalidraw"), r#"{"type":"excalidraw","elements":[]}"#).unwrap();

        let cc = |p: &str| format!("{p}.conflict");
        let msg = |_: &[String]| "sync".to_string();
        let mut opts = Options::new(&cc, &msg);
        opts.first = First::Merge;
        opts.merger = &SmartMerger;

        let out_a = sync(&SafeFolder::new(dev_a.clone()), &remote, &state_a, &opts).unwrap();
        assert_eq!(out_a.uploaded.len(), 2);

        let out_b = sync(&SafeFolder::new(dev_b.clone()), &remote, &state_b, &opts).unwrap();
        assert_eq!(out_b.downloaded.len(), 2);
        assert!(dev_b.join("board.excalidraw").exists());

        std::fs::write(dev_a.join("note.md"), "# Title\n\nline 1 edited by A\n\nline 2\n").unwrap();
        std::fs::write(dev_b.join("note.md"), "# Title\n\nline 1\n\nline 2 edited by B\n").unwrap();

        sync(&SafeFolder::new(dev_a.clone()), &remote, &state_a, &opts).unwrap();
        let out_b2 = sync(&SafeFolder::new(dev_b.clone()), &remote, &state_b, &opts).unwrap();
        assert!(out_b2.conflicts.is_empty());
        let merged = std::fs::read_to_string(dev_b.join("note.md")).unwrap();
        assert!(merged.contains("edited by A"));
        assert!(merged.contains("edited by B"));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn smart_merger_merges_index_json_fields() {
        let base = br#"{"docs":{"a":{"title":"A","pinned":false},"b":{"title":"B","pinned":false}}}"#;
        let ours = br#"{"docs":{"a":{"title":"A","pinned":true},"b":{"title":"B","pinned":false},"c":{"title":"C"}}}"#;
        let theirs = br#"{"docs":{"a":{"title":"A","pinned":false},"b":{"title":"B2","pinned":false},"d":{"title":"D"}}}"#;
        match SmartMerger.merge(".quiet/index.json", Some(base), ours, theirs) {
            Merged::Clean(bytes) => {
                let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(v["docs"]["a"]["pinned"], true);
                assert_eq!(v["docs"]["b"]["title"], "B2");
                assert_eq!(v["docs"]["c"]["title"], "C");
                assert_eq!(v["docs"]["d"]["title"], "D");
            }
            Merged::Conflict { .. } => panic!("expected clean json merge"),
        }
    }

    #[test]
    fn safe_folder_snapshots_sqlite() {
        let root = crate::vfs::temp_dir().join(format!("quiet-sqlite-snap-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let db_path = root.join("table.sqlite");
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'hello');").unwrap();

        let folder = SafeFolder::new(root.clone());
        let bytes = folder.read("table.sqlite").unwrap();
        assert!(bytes.starts_with(b"SQLite format 3\0"));

        drop(conn);
        let _ = std::fs::remove_dir_all(&root);
    }
}
