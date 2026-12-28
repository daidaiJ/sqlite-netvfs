//! OpenDAL-backed `DurableStore` for S3 and S3-compatible endpoints.
//!
//! OpenDAL 0.52 is pinned (`services-s3` only) so asynchronous conditional
//! writes are available on Rust 1.75+. No generic retry layer is attached:
//! conditional writes are reconciled by the protocol layer instead of being
//! replayed blindly.

use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::time::Duration;

use opendal::layers::TimeoutLayer;
use opendal::services::S3;
use opendal::Operator;

use crate::store::{DurableStore, ListEntry, ObjectMeta, StoreError};

#[derive(Debug, Clone)]
pub struct S3StoreConfig {
    pub url: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    pub role_arn: Option<String>,
    pub external_id: Option<String>,
    pub force_path_style: bool,
    pub virtual_host_style: bool,
    pub ca_bundle: Option<String>,
    pub connect_timeout_ms: u64,
    pub request_timeout_ms: u64,
    pub concurrency: usize,
    pub part_size_mb: usize,
    pub storage_class: Option<String>,
    pub sse: Option<String>,
    pub kms_key_id: Option<String>,
    pub checksum_algorithm: Option<String>,
    pub disable_config_load: bool,
    pub max_retries: u64,
}

impl Default for S3StoreConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            endpoint: None,
            region: None,
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            role_arn: None,
            external_id: None,
            force_path_style: false,
            virtual_host_style: false,
            ca_bundle: None,
            connect_timeout_ms: 5_000,
            request_timeout_ms: 30_000,
            concurrency: 4,
            part_size_mb: 8,
            storage_class: None,
            sse: None,
            kms_key_id: None,
            checksum_algorithm: None,
            disable_config_load: false,
            max_retries: 4,
        }
    }
}

/// Parse `s3://bucket/prefix` into `(bucket, prefix)` with no surrounding
/// slashes in `prefix`.
pub fn parse_s3_url(url: &str) -> Result<(String, String), String> {
    let rest = url
        .strip_prefix("s3://")
        .ok_or_else(|| format!("invalid S3 URL '{}': expected s3://bucket/prefix", url))?;
    let rest = rest.trim_end_matches('/');
    let (bucket, prefix) = match rest.split_once('/') {
        Some((b, p)) => (b, p.trim_matches('/')),
        None => (rest, ""),
    };
    if bucket.is_empty() {
        return Err(format!("invalid S3 URL '{}': missing bucket", url));
    }
    for seg in prefix.split('/') {
        if seg == "." || seg == ".." {
            return Err(format!("invalid S3 URL '{}': bad prefix segment", url));
        }
    }
    Ok((bucket.to_string(), prefix.to_string()))
}

pub fn display_s3_url(bucket: &str, prefix: &str) -> String {
    if prefix.is_empty() {
        format!("s3://{}", bucket)
    } else {
        format!("s3://{}/{}", bucket, prefix)
    }
}

fn env_first(keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Ok(value) = std::env::var(key) {
            if !value.is_empty() {
                return Some(value);
            }
        }
    }
    None
}

fn split_pem_certificates(pem: &str) -> Vec<Vec<u8>> {
    let mut blocks = Vec::new();
    let mut current = String::new();
    let mut in_block = false;
    for line in pem.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("-----BEGIN CERTIFICATE-----") {
            in_block = true;
            current.clear();
            current.push_str(trimmed);
            current.push('\n');
        } else if in_block {
            current.push_str(trimmed);
            current.push('\n');
            if trimmed.starts_with("-----END CERTIFICATE-----") {
                blocks.push(current.as_bytes().to_vec());
                in_block = false;
            }
        }
    }
    blocks
}

fn build_http_client(config: &S3StoreConfig) -> Result<reqwest::Client, StoreError> {
    let connect = Duration::from_millis(config.connect_timeout_ms.max(100));
    let timeout = Duration::from_millis(config.request_timeout_ms.max(100));
    let mut builder = reqwest::Client::builder()
        .connect_timeout(connect)
        .timeout(timeout);
    if let Some(path) = &config.ca_bundle {
        let pem = std::fs::read_to_string(path).map_err(|e| {
            StoreError::permanent(format!("read CA bundle {}: {}", path, e))
        })?;
        let blocks = split_pem_certificates(&pem);
        if blocks.is_empty() {
            return Err(StoreError::permanent(format!(
                "CA bundle {} has no CERTIFICATE blocks",
                path
            )));
        }
        for block in blocks {
            let cert = reqwest::Certificate::from_pem(&block).map_err(|e| {
                StoreError::permanent(format!("parse CA certificate from {}: {}", path, e))
            })?;
            builder = builder.add_root_certificate(cert);
        }
    }
    builder
        .build()
        .map_err(|e| StoreError::permanent(format!("build HTTP client: {}", e)))
}

fn map_read_error(e: opendal::Error) -> StoreError {
    match e.kind() {
        opendal::ErrorKind::NotFound => StoreError::NotFound,
        opendal::ErrorKind::Unsupported => StoreError::unsupported(e.to_string()),
        opendal::ErrorKind::ConfigInvalid | opendal::ErrorKind::PermissionDenied => {
            StoreError::permanent(e.to_string())
        }
        _ => StoreError::retryable(e.to_string()),
    }
}

fn map_write_error(e: opendal::Error) -> StoreError {
    match e.kind() {
        opendal::ErrorKind::ConditionNotMatch | opendal::ErrorKind::AlreadyExists => {
            StoreError::PreconditionFailed { current_etag: None }
        }
        opendal::ErrorKind::NotFound => StoreError::NotFound,
        opendal::ErrorKind::Unsupported => StoreError::unsupported(e.to_string()),
        opendal::ErrorKind::ConfigInvalid | opendal::ErrorKind::PermissionDenied => {
            StoreError::permanent(e.to_string())
        }
        opendal::ErrorKind::RateLimited => StoreError::retryable(e.to_string()),
        // Timeout/5xx/unknown: the write may have committed. Reconcile first.
        _ => StoreError::Ambiguous {
            cause: e.to_string(),
        },
    }
}

fn meta_from_opendal(meta: &opendal::Metadata) -> ObjectMeta {
    ObjectMeta {
        size: meta.content_length(),
        etag: meta.etag().map(|s| s.to_string()),
        last_modified_ms: meta
            .last_modified()
            .map(|dt| dt.timestamp_millis().max(0) as u64),
    }
}

pub struct S3Store {
    op: Operator,
    rt: tokio::runtime::Runtime,
    bucket: String,
    prefix: String,
    concurrency: usize,
    part_size: usize,
    max_retries: u64,
}

impl S3Store {
    pub fn connect(config: &S3StoreConfig) -> Result<Self, StoreError> {
        let (bucket, prefix) = parse_s3_url(&config.url).map_err(StoreError::permanent)?;
        let root = if prefix.is_empty() {
            "/".to_string()
        } else {
            format!("/{}/", prefix)
        };
        let mut builder = S3::default().bucket(&bucket).root(&root);
        let region = config
            .region
            .clone()
            .or_else(|| env_first(&["AWS_REGION", "AWS_DEFAULT_REGION"]));
        if let Some(region) = region {
            builder = builder.region(&region);
        }
        let endpoint = config
            .endpoint
            .clone()
            .or_else(|| env_first(&["AWS_ENDPOINT_URL", "AWS_ENDPOINT"]));
        if let Some(endpoint) = endpoint {
            builder = builder.endpoint(&endpoint);
        }
        let access_key = config
            .access_key_id
            .clone()
            .or_else(|| env_first(&["AWS_ACCESS_KEY_ID"]));
        if let Some(access_key) = access_key {
            builder = builder.access_key_id(&access_key);
        }
        let secret_key = config
            .secret_access_key
            .clone()
            .or_else(|| env_first(&["AWS_SECRET_ACCESS_KEY"]));
        if let Some(secret_key) = secret_key {
            builder = builder.secret_access_key(&secret_key);
        }
        let session_token = config
            .session_token
            .clone()
            .or_else(|| env_first(&["AWS_SESSION_TOKEN"]));
        if let Some(session_token) = session_token {
            builder = builder.session_token(&session_token);
        }
        if let Some(role_arn) = &config.role_arn {
            builder = builder.role_arn(role_arn);
            if let Some(external_id) = &config.external_id {
                builder = builder.external_id(external_id);
            }
        }
        if config.disable_config_load {
            builder = builder.disable_config_load();
        }
        if config.virtual_host_style && !config.force_path_style {
            builder = builder.enable_virtual_host_style();
        }
        if let Some(storage_class) = &config.storage_class {
            builder = builder.default_storage_class(storage_class);
        }
        if let Some(sse) = &config.sse {
            let normalized = sse.to_ascii_uppercase();
            if normalized == "AES256" || normalized == "SSE-S3" {
                builder = builder.server_side_encryption_with_s3_key();
            } else if normalized == "AWS:KMS"
                || normalized == "SSE-KMS"
                || normalized == "KMS"
            {
                match &config.kms_key_id {
                    Some(key_id) => {
                        builder = builder.server_side_encryption_with_customer_managed_kms_key(key_id)
                    }
                    None => builder = builder.server_side_encryption_with_aws_managed_kms_key(),
                }
            } else {
                builder = builder.server_side_encryption(sse);
            }
        }
        if let Some(algorithm) = &config.checksum_algorithm {
            builder = builder.checksum_algorithm(algorithm);
        }
        let http_client = build_http_client(config)?;
        builder = builder.http_client(opendal::raw::HttpClient::with(http_client));

        let request_timeout = Duration::from_millis(config.request_timeout_ms.max(100));
        let io_timeout = Duration::from_millis(config.request_timeout_ms.max(100));
        let timeout_layer = TimeoutLayer::new()
            .with_timeout(request_timeout)
            .with_io_timeout(io_timeout);
        let op = Operator::new(builder)
            .map_err(|e| StoreError::permanent(format!("build S3 operator: {}", e)))?
            .layer(timeout_layer)
            .finish();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| StoreError::permanent(format!("build tokio runtime: {}", e)))?;
        Ok(Self {
            op,
            rt,
            bucket,
            prefix,
            concurrency: config.concurrency.max(1),
            part_size: (config.part_size_mb.max(5) * 1024 * 1024).max(5 * 1024 * 1024),
            max_retries: config.max_retries,
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn url(&self) -> String {
        display_s3_url(&self.bucket, &self.prefix)
    }

    pub fn max_retries(&self) -> u64 {
        self.max_retries
    }

    /// Startup capability probe. Fails closed when conditional writes are
    /// missing or ignored by the endpoint.
    pub fn probe(&self) -> Result<(), String> {
        let cap = self.op.info().full_capability();
        let mut missing = Vec::new();
        if !cap.read {
            missing.push("read");
        }
        if !cap.write {
            missing.push("write");
        }
        if !cap.delete {
            missing.push("delete");
        }
        if !cap.list {
            missing.push("list");
        }
        if !cap.write_with_if_not_exists {
            missing.push("write_with_if_not_exists");
        }
        if !cap.write_with_if_match {
            missing.push("write_with_if_match");
        }
        if !missing.is_empty() {
            return Err(format!(
                "S3 endpoint lacks required capabilities: {}",
                missing.join(", ")
            ));
        }
        let key = format!(
            ".netvfs-probe-{}-{}",
            std::process::id(),
            crate::time::now_ms()
        );
        let cleanup = |store: &S3Store| {
            let _ = store.delete(&key);
        };
        let first = match self.put_create(&key, b"netvfs-probe-1") {
            Ok(meta) => meta,
            Err(e) => {
                cleanup(self);
                return Err(format!("S3 probe create failed: {}", e));
            }
        };
        match self.put_create(&key, b"netvfs-probe-2") {
            Err(StoreError::PreconditionFailed { .. }) => {}
            Ok(_) => {
                cleanup(self);
                return Err("S3 endpoint ignored If-None-Match: * on PUT".into());
            }
            Err(e) => {
                cleanup(self);
                return Err(format!("S3 probe duplicate create failed: {}", e));
            }
        }
        let etag = match first.etag {
            Some(etag) => etag,
            None => {
                cleanup(self);
                return Err("S3 probe create returned no ETag".into());
            }
        };
        match self.put_if_match(&key, b"netvfs-probe-3", "\"netvfs-wrong-etag\"") {
            Err(StoreError::PreconditionFailed { .. }) => {}
            Ok(_) => {
                cleanup(self);
                return Err("S3 endpoint ignored If-Match on PUT".into());
            }
            Err(e) => {
                cleanup(self);
                return Err(format!("S3 probe wrong If-Match failed: {}", e));
            }
        }
        if let Err(e) = self.put_if_match(&key, b"netvfs-probe-3", &etag) {
            cleanup(self);
            return Err(format!("S3 probe valid If-Match failed: {}", e));
        }
        match self.get(&key) {
            Ok(data) if data == b"netvfs-probe-3" => {}
            Ok(_) => {
                cleanup(self);
                return Err("S3 probe read returned unexpected bytes".into());
            }
            Err(e) => {
                cleanup(self);
                return Err(format!("S3 probe read failed: {}", e));
            }
        }
        match self.get_range(&key, 0, 6) {
            Ok(data) if data == b"netvfs" => {}
            Ok(_) => {
                cleanup(self);
                return Err("S3 probe range read returned unexpected bytes".into());
            }
            Err(e) => {
                cleanup(self);
                return Err(format!("S3 probe range read failed: {}", e));
            }
        }
        // List is best-effort: correctness never depends on listing.
        let _ = self.list("");
        cleanup(self);
        Ok(())
    }

    fn async_read(&self, key: &str, range: Option<(u64, u64)>) -> Result<Vec<u8>, StoreError> {
        let key = key.to_string();
        self.rt.block_on(async move {
            let fut = self.op.read_with(&key);
            let buf = match range {
                Some((start, end)) => fut.range(start..end).await,
                None => fut.await,
            };
            buf.map(|b| b.to_vec()).map_err(map_read_error)
        })
    }
}

impl DurableStore for S3Store {
    fn get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        self.async_read(key, None)
    }

    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>, StoreError> {
        if start >= end {
            return Ok(Vec::new());
        }
        self.async_read(key, Some((start, end)))
    }

    fn stat(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        let key = key.to_string();
        self.rt.block_on(async move {
            self.op
                .stat_with(&key)
                .await
                .map(|m| meta_from_opendal(&m))
                .map_err(map_read_error)
        })
    }

    fn put_create(&self, key: &str, data: &[u8]) -> Result<ObjectMeta, StoreError> {
        let key = key.to_string();
        let body = data.to_vec();
        self.rt.block_on(async move {
            self.op
                .write_with(&key, body)
                .if_not_exists(true)
                .await
                .map(|m| meta_from_opendal(&m))
                .map_err(map_write_error)
        })
    }

    fn put_if_match(&self, key: &str, data: &[u8], etag: &str) -> Result<ObjectMeta, StoreError> {
        let key = key.to_string();
        let body = data.to_vec();
        let etag = etag.to_string();
        self.rt.block_on(async move {
            self.op
                .write_with(&key, body)
                .if_match(&etag)
                .await
                .map(|m| meta_from_opendal(&m))
                .map_err(map_write_error)
        })
    }

    fn put(&self, key: &str, data: &[u8]) -> Result<ObjectMeta, StoreError> {
        let key = key.to_string();
        let body = data.to_vec();
        self.rt.block_on(async move {
            self.op
                .write_with(&key, body)
                .await
                .map(|m| meta_from_opendal(&m))
                .map_err(map_write_error)
        })
    }

    fn put_file_create(&self, key: &str, path: &Path) -> Result<ObjectMeta, StoreError> {
        let key_owned = key.to_string();
        let path_owned = path.to_path_buf();
        // Content-addressed snapshot keys are immutable; reuse an existing
        // object when its size matches, otherwise stream a multipart upload.
        match self.stat(&key_owned) {
            Ok(meta) => {
                let local_len = std::fs::metadata(&path_owned)
                    .map_err(|e| StoreError::permanent(format!("stat {}: {}", path_owned.display(), e)))?
                    .len();
                if meta.size == local_len {
                    return Ok(meta);
                }
                return Err(StoreError::PreconditionFailed {
                    current_etag: meta.etag,
                });
            }
            Err(StoreError::NotFound) => {}
            Err(e) => return Err(e),
        }
        let part_size = self.part_size;
        let concurrency = self.concurrency;
        self.rt.block_on(async move {
            let mut writer = match self
                .op
                .writer_with(&key_owned)
                .chunk(part_size)
                .concurrent(concurrency)
                .await
            {
                Ok(writer) => writer,
                Err(e) => return Err(map_write_error(e)),
            };
            let mut file = match File::open(&path_owned) {
                Ok(file) => file,
                Err(e) => {
                    let _ = writer.abort().await;
                    return Err(StoreError::permanent(format!(
                        "open {}: {}",
                        path_owned.display(),
                        e
                    )));
                }
            };
            let mut buf = vec![0u8; part_size.min(1024 * 1024)];
            loop {
                let n = match file.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(e) => {
                        let _ = writer.abort().await;
                        return Err(StoreError::permanent(format!(
                            "read {}: {}",
                            path_owned.display(),
                            e
                        )));
                    }
                };
                if let Err(e) = writer.write(buf[..n].to_vec()).await {
                    let _ = writer.abort().await;
                    return Err(map_write_error(e));
                }
            }
            writer
                .close()
                .await
                .map(|m| meta_from_opendal(&m))
                .map_err(map_write_error)
        })
    }

    fn list(&self, prefix: &str) -> Result<Vec<ListEntry>, StoreError> {
        let prefix = prefix.to_string();
        self.rt.block_on(async move {
            let entries = self
                .op
                .list_with(&prefix)
                .recursive(true)
                .await
                .map_err(map_read_error)?;
            Ok(entries
                .into_iter()
                .map(|entry| {
                    let meta = entry.metadata();
                    ListEntry {
                        key: entry.path().to_string(),
                        size: meta.content_length(),
                        etag: meta.etag().map(|s| s.to_string()),
                        last_modified_ms: meta
                            .last_modified()
                            .map(|dt| dt.timestamp_millis().max(0) as u64),
                    }
                })
                .collect())
        })
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        let key = key.to_string();
        self.rt.block_on(async move {
            match self.op.delete(&key).await {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(map_write_error(e)),
            }
        })
    }
}
