use super::util::exchange;
use super::{
    block_on_bounded, fanout_concurrency, read_guest_string, wrap, write_in_order, BatchResult,
    HostIoError, HostState, ResponseText,
};
use crate::storage::S3Storage;
use crate::wasm_runtime::budget::{
    base64_len, s3_host_bytes, ChargedJsonError, Hold, HostCaps, Refused,
};
use crate::wasm_runtime::storage_scope::{self, Operation, Unserved};
use base64::{engine::general_purpose, Engine};
use cufflink_storage::{CannedAcl, UploadOptions};
use cufflink_types::host::storage::{
    HeadRequest, HeadResponse, StorageErrorEnvelope, StorageErrorKind, UploadRequest,
    UploadResponse,
};
use reqwest::header::HeaderValue;
use std::cell::Cell;
use std::collections::HashSet;
use std::sync::Arc;
use wasmtime::{Caller, Linker};

pub(super) fn register(
    linker: &mut Linker<HostState>,
    names: &mut HashSet<&'static str>,
) -> eyre::Result<()> {
    wrap(
        linker,
        names,
        "s3_download",
        |mut caller: Caller<'_, HostState>,
         bucket_ptr: i32,
         bucket_len: i32,
         key_ptr: i32,
         key_len: i32|
         -> i32 {
            let bucket = host_try!(read_guest_string(
                &mut caller,
                "s3_download",
                bucket_ptr,
                bucket_len
            ));

            let key = host_try!(read_guest_string(
                &mut caller,
                "s3_download",
                key_ptr,
                key_len
            ));

            let Some(storage) =
                caller
                    .data()
                    .counted_store("download", Operation::Read, &bucket, &[&key])
            else {
                return -1;
            };

            caller.data_mut().clear_host_response();
            let limits = Arc::clone(&caller.data().limits);
            let mut hold = caller.data().hold();

            let result = read(
                "download",
                block_on_bounded(&caller.data().bounds(), async {
                    let bytes = fetch_object(
                        &storage,
                        &bucket,
                        &key,
                        &mut hold,
                        &limits.budget.caps,
                        "s3_download",
                    )
                    .await?;
                    Ok::<String, Fetch>(general_purpose::STANDARD.encode(bytes))
                }),
            );

            match result {
                Ok(b64) => {
                    hold.shrink_to(b64.capacity());
                    caller.data_mut().set_charged_response(b64, hold);
                    0
                }
                Err(HostIoError::Failed(Fetch::Refused(refused))) => {
                    caller.data_mut().refused(refused)
                }
                Err(_) => -1,
            }
        },
    )?;

    wrap(
        linker,
        names,
        "s3_download_many",
        |mut caller: Caller<'_, HostState>, items_ptr: i32, items_len: i32| -> i32 {
            const PATH: &str = "s3_download_many";
            let items_json = host_try!(read_guest_string(&mut caller, PATH, items_ptr, items_len));
            let mut parsed = caller.data().hold();
            if let Err(capacity) = parsed.grow(items_json.len()) {
                return caller.data_mut().refused(Refused::Budget(capacity));
            }
            let items: Vec<S3Item> = match serde_json::from_str(&items_json) {
                Ok(v) => v,
                Err(e) => {
                    tracing::error!("[wasm] s3_download_many: bad input: {}", e);
                    return -1;
                }
            };
            drop(items_json);
            let limits = Arc::clone(&caller.data().limits);
            let caps = &limits.budget.caps;
            if let Err(cap) = caps.fanout(PATH, items.len()) {
                counted("download", StorageErrorKind::TooLarge.as_str(), items.len());
                return caller.data_mut().refused(Refused::Cap(cap));
            }
            let items: Vec<(S3Item, Result<S3Storage, String>, Hold)> = items
                .into_iter()
                .map(|item| {
                    let store = caller
                        .data()
                        .storage_for(Operation::Read, &item.bucket, &[&item.key], None)
                        .map_err(|refused| {
                            count("download", warn_refusal("download", &refused).as_str());
                            item_refusal(&refused)
                        });
                    (item, store, parsed.sibling())
                })
                .collect();
            let fetching = items.iter().filter(|(_, store, _)| store.is_ok()).count();
            let finished = Cell::new(0);
            let finished = &finished;
            caller.data_mut().clear_host_response();
            let mut hold = caller.data().hold();

            let result = block_on_bounded(&caller.data().bounds(), async {
                let fetches = items.into_iter().map(|(item, store, mut held)| async move {
                    let storage = match store {
                        Ok(storage) => storage,
                        Err(refused) => return Ok((BatchResult::err(&refused), held)),
                    };
                    let fetched = read(
                        "download",
                        fetch_object(&storage, &item.bucket, &item.key, &mut held, caps, PATH)
                            .await
                            .map_err(HostIoError::Failed),
                    );
                    finished.set(finished.get() + 1);
                    match fetched {
                        Ok(bytes) => {
                            let b64 = general_purpose::STANDARD.encode(bytes);
                            Ok((
                                BatchResult::ok(serde_json::json!({ "data_b64": b64 })),
                                held,
                            ))
                        }
                        Err(HostIoError::Failed(Fetch::Refused(refused))) => Err(refused),
                        Err(ended) => Ok((BatchResult::err(&ended.to_string()), held)),
                    }
                });
                let mut text = ResponseText::new(&mut hold, caps, PATH);
                write_in_order(fetches, fanout_concurrency(), &mut text)
                    .await
                    .map(|()| text.into_text())
            });
            drop(parsed);

            match result {
                Ok(text) => {
                    caller.data_mut().set_charged_response(text, hold);
                    0
                }
                Err(ended) => {
                    counted(
                        "download",
                        batch_ended(&ended).as_str(),
                        fetching - finished.get(),
                    );
                    match ended {
                        HostIoError::Failed(ChargedJsonError::Capacity(refused)) => {
                            caller.data_mut().refused(refused)
                        }
                        _ => -1,
                    }
                }
            }
        },
    )?;

    wrap(
        linker,
        names,
        "s3_presign_upload",
        |mut caller: Caller<'_, HostState>,
         bucket_ptr: i32,
         bucket_len: i32,
         key_ptr: i32,
         key_len: i32,
         content_type_ptr: i32,
         content_type_len: i32,
         expires_secs: i32|
         -> i32 {
            let bucket = host_try!(read_guest_string(
                &mut caller,
                "s3_presign_upload",
                bucket_ptr,
                bucket_len
            ));
            let key = host_try!(read_guest_string(
                &mut caller,
                "s3_presign_upload",
                key_ptr,
                key_len
            ));
            let content_type = host_try!(read_guest_string(
                &mut caller,
                "s3_presign_upload",
                content_type_ptr,
                content_type_len
            ));

            let Some(storage) =
                caller
                    .data()
                    .counted_store("presign_upload", Operation::Presign, &bucket, &[&key])
            else {
                return -1;
            };

            let signed = settled(
                "presign_upload",
                block_on_bounded(
                    &caller.data().bounds(),
                    storage.presign_upload_to_bucket(
                        &bucket,
                        &key,
                        &content_type,
                        expires_secs as u64,
                    ),
                ),
            );

            match signed {
                Some(url) => caller.data_mut().respond("s3_presign_upload", url),
                None => -1,
            }
        },
    )?;

    wrap(
        linker,
        names,
        "s3_presign_download",
        |mut caller: Caller<'_, HostState>,
         bucket_ptr: i32,
         bucket_len: i32,
         key_ptr: i32,
         key_len: i32,
         expires_secs: i32|
         -> i32 {
            let bucket = host_try!(read_guest_string(
                &mut caller,
                "s3_presign_download",
                bucket_ptr,
                bucket_len
            ));
            let key = host_try!(read_guest_string(
                &mut caller,
                "s3_presign_download",
                key_ptr,
                key_len
            ));

            let Some(storage) = caller.data().counted_store(
                "presign_download",
                Operation::Presign,
                &bucket,
                &[&key],
            ) else {
                return -1;
            };

            let signed = settled(
                "presign_download",
                block_on_bounded(
                    &caller.data().bounds(),
                    storage.presign_download_to_bucket(&bucket, &key, expires_secs as u64),
                ),
            );

            match signed {
                Some(url) => caller.data_mut().respond("s3_presign_download", url),
                None => -1,
            }
        },
    )?;

    wrap(
        linker,
        names,
        "s3_delete",
        |mut caller: Caller<'_, HostState>,
         bucket_ptr: i32,
         bucket_len: i32,
         key_ptr: i32,
         key_len: i32|
         -> i32 {
            let bucket = host_try!(read_guest_string(
                &mut caller,
                "s3_delete",
                bucket_ptr,
                bucket_len
            ));
            let key = host_try!(read_guest_string(
                &mut caller,
                "s3_delete",
                key_ptr,
                key_len
            ));

            let Some(storage) =
                caller
                    .data()
                    .counted_store("delete", Operation::Delete, &bucket, &[&key])
            else {
                return -1;
            };

            settled(
                "delete",
                block_on_bounded(
                    &caller.data().bounds(),
                    storage.delete_from_bucket(&bucket, &key),
                ),
            )
            .map_or(-1, |()| 0)
        },
    )?;

    Ok(())
}

pub(crate) enum Fetch {
    Refused(Refused),
    Missing(eyre::Report),
    Failed(eyre::Report),
}

impl std::fmt::Display for Fetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(refused) => refused.fmt(f),
            Self::Missing(e) | Self::Failed(e) => e.fmt(f),
        }
    }
}

pub(super) async fn fetch_object(
    storage: &S3Storage,
    bucket: &str,
    key: &str,
    hold: &mut Hold,
    caps: &HostCaps,
    path: &'static str,
) -> Result<Vec<u8>, Fetch> {
    read_object(storage, bucket, key, |size| {
        caps.response(
            path,
            base64_len(usize::try_from(size).unwrap_or(usize::MAX)),
        )
        .map_err(Refused::Cap)?;
        hold.grow(s3_host_bytes(size)).map_err(Refused::Budget)
    })
    .await
}

pub(crate) async fn read_object(
    storage: &S3Storage,
    bucket: &str,
    key: &str,
    reserve: impl FnOnce(u64) -> Result<(), Refused>,
) -> Result<Vec<u8>, Fetch> {
    let failed = || {
        eyre::eyre!(
            "{} download failed for {bucket}/{key}",
            storage.backend_kind()
        )
    };
    let size = match storage.head_in_bucket(bucket, key).await {
        Ok(Some(meta)) => meta.size,
        Ok(None) => return Err(Fetch::Missing(failed())),
        Err(e) => return Err(Fetch::Failed(e.wrap_err(failed()))),
    };
    reserve(size).map_err(Fetch::Refused)?;
    let reader = match storage.open_read(bucket, key).await {
        Ok(Some(reader)) => reader,
        Ok(None) => return Err(Fetch::Missing(failed())),
        Err(e) => return Err(Fetch::Failed(e.wrap_err(failed()))),
    };
    read_within(reader.stream, size)
        .await
        .map_err(|e| Fetch::Failed(e.wrap_err(failed())))
}

async fn read_within(
    mut stream: futures_util::stream::BoxStream<'static, eyre::Result<bytes::Bytes>>,
    size: u64,
) -> eyre::Result<Vec<u8>> {
    use futures_util::StreamExt;
    let size = usize::try_from(size)?;
    let mut bytes = Vec::with_capacity(size);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if chunk.len() > size - bytes.len() {
            eyre::bail!("the object grew past the {size} bytes it was read for");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(serde::Deserialize)]
struct S3Item {
    bucket: String,
    key: String,
}

fn item_refusal(refused: &Unserved) -> String {
    match refused {
        Unserved::Denied(_) => "storage access denied".to_string(),
        Unserved::NotConfigured(_) | Unserved::Backend(_) => refused.to_string(),
    }
}

impl HostState {
    pub(super) fn storage_for(
        &self,
        operation: Operation,
        bucket: &str,
        keys: &[&str],
        acl: Option<CannedAcl>,
    ) -> Result<S3Storage, Unserved> {
        let guest = storage_scope::Guest {
            tenant_id: self.identity.tenant_id,
            tenant_slug: &self.identity.tenant_slug,
            service_name: &self.identity.service_name,
            policies: &self.policies,
        };
        storage_scope::resolve(&self.app_state, &guest, operation, bucket, keys, acl)
    }

    /// The store for a call that answers only success or `-1`.
    pub(super) fn guest_store(
        &self,
        path: &'static str,
        operation: Operation,
        bucket: &str,
        keys: &[&str],
    ) -> Option<S3Storage> {
        self.storage_for(operation, bucket, keys, None)
            .map_err(|refused| match refused {
                Unserved::Denied(_) => {}
                refused => tracing::error!("[wasm] {path}: {refused}"),
            })
            .ok()
    }

    /// The store for a call that answers only success or `-1`, its refusal
    /// counted under `op`.
    fn counted_store(
        &self,
        op: &'static str,
        operation: Operation,
        bucket: &str,
        keys: &[&str],
    ) -> Option<S3Storage> {
        self.storage_for(operation, bucket, keys, None)
            .map_err(|refused| count(op, warn_refusal(op, &refused).as_str()))
            .ok()
    }

    fn guest_storage(
        &self,
        op: &'static str,
        operation: Operation,
        bucket: &str,
        key: &str,
        acl: Option<CannedAcl>,
    ) -> Result<S3Storage, StorageErrorEnvelope> {
        if key.is_empty() {
            return Err(error(StorageErrorKind::Denied, "the key is empty"));
        }
        self.storage_for(operation, bucket, &[key], acl)
            .map_err(|refused| unserved(op, &refused))
    }

    fn stored<T>(
        &self,
        op: &'static str,
        call: impl std::future::Future<Output = eyre::Result<T>>,
    ) -> Result<T, StorageErrorEnvelope> {
        block_on_bounded(&self.bounds(), call).map_err(|ended| unstored(op, ended))
    }
}

/// The guest's answer to a call no store was resolved for.
fn unserved(op: &'static str, refused: &Unserved) -> StorageErrorEnvelope {
    error(warn_refusal(op, refused), refused.to_string())
}

/// The kind of a call no store was resolved for, warning a store that is
/// missing or failed with its whole error; a refusal is the guest's own and is
/// not warned.
fn warn_refusal(op: &'static str, refused: &Unserved) -> StorageErrorKind {
    let (kind, cause) = match refused {
        Unserved::Denied(_) => (StorageErrorKind::Denied, None),
        Unserved::NotConfigured(why) => (StorageErrorKind::NotConfigured, Some(why.to_string())),
        Unserved::Backend(e) => (StorageErrorKind::Backend, Some(format!("{e:#}"))),
    };
    if let Some(cause) = cause {
        warn_failed(op, kind, &cause);
    }
    kind
}

/// The guest's answer to a store call that ended without a result: the
/// store's error or the run's deadline, warned with the whole error chain,
/// which can name the bucket, key and host, while the guest is told only its
/// outermost text.
fn unstored(op: &'static str, ended: HostIoError<eyre::Report>) -> StorageErrorEnvelope {
    error(warn_ended(op, &ended), ended.to_string())
}

/// The kind of a call that ended without a result, warned with its whole
/// error.
fn warn_ended<E: std::fmt::Display>(op: &'static str, ended: &HostIoError<E>) -> StorageErrorKind {
    let kind = match ended {
        HostIoError::Failed(_) => StorageErrorKind::Backend,
        HostIoError::TimedOut(_) | HostIoError::Cancelled => StorageErrorKind::Timeout,
    };
    warn_failed(op, kind, &format!("{ended:#}"));
    kind
}

/// Counts a call that answers only its result or nothing, warning one that
/// failed or was cut.
fn settled<T>(op: &'static str, outcome: Result<T, HostIoError<eyre::Report>>) -> Option<T> {
    count(
        op,
        outcome
            .as_ref()
            .map_or_else(|ended| warn_ended(op, ended).as_str(), |_| "ok"),
    );
    outcome.ok()
}

/// Counts a guest's read by how it ended. A missing object is the guest's to
/// expect and an object past its caps the guest's own refusal, so neither is
/// warned; a read the store failed or the deadline cut is.
fn read<T>(
    op: &'static str,
    outcome: Result<T, HostIoError<Fetch>>,
) -> Result<T, HostIoError<Fetch>> {
    count(
        op,
        match &outcome {
            Ok(_) => "ok",
            Err(HostIoError::Failed(Fetch::Missing(_))) => "not_found",
            Err(HostIoError::Failed(Fetch::Refused(_))) => StorageErrorKind::TooLarge.as_str(),
            Err(ended) => warn_ended(op, ended).as_str(),
        },
    );
    outcome
}

/// The kind a `download_many` counts for the objects it had not read when it
/// ended: the response past its cap is the guest's own refusal and is not
/// warned; a deadline, or a result the platform could not write, is.
fn batch_ended(ended: &HostIoError<ChargedJsonError>) -> StorageErrorKind {
    match ended {
        HostIoError::Failed(ChargedJsonError::Capacity(_)) => StorageErrorKind::TooLarge,
        HostIoError::Failed(ChargedJsonError::Syntax(_))
        | HostIoError::TimedOut(_)
        | HostIoError::Cancelled => warn_ended("download", ended),
    }
}

fn warn_failed(op: &'static str, kind: StorageErrorKind, cause: &str) {
    tracing::warn!(
        target: "cufflink::storage",
        op,
        kind = kind.as_str(),
        error = %cause,
        "object storage call failed"
    );
}

pub(super) fn register_v2(
    linker: &mut Linker<HostState>,
    names: &mut HashSet<&'static str>,
) -> eyre::Result<()> {
    wrap(
        linker,
        names,
        "s3_upload",
        |mut caller: Caller<'_, HostState>, ptr: i32, len: i32| -> i32 {
            exchange(
                &mut caller,
                "s3_upload",
                (ptr, len),
                |reason| uploaded(None, Err(error(StorageErrorKind::Denied, reason))),
                |state, request: UploadRequest| uploaded(request.acl, upload(state, request)),
            )
        },
    )?;
    wrap(
        linker,
        names,
        "s3_head",
        |mut caller: Caller<'_, HostState>, ptr: i32, len: i32| -> i32 {
            exchange(
                &mut caller,
                "s3_head",
                (ptr, len),
                |reason| headed(Err(error(StorageErrorKind::Denied, reason))),
                |state, request| headed(head(state, &request)),
            )
        },
    )
}

fn error(kind: StorageErrorKind, message: impl Into<String>) -> StorageErrorEnvelope {
    StorageErrorEnvelope {
        kind,
        message: message.into(),
    }
}

fn count(op: &'static str, result: &'static str) {
    counted(op, result, 1);
}

fn counted(op: &'static str, result: &'static str, calls: usize) {
    if calls > 0 {
        metrics::counter!("cufflink_host_storage_v2_total", "op" => op, "result" => result)
            .increment(u64::try_from(calls).unwrap_or(u64::MAX));
    }
}

fn uploaded(
    acl: Option<CannedAcl>,
    outcome: Result<UploadResponse, StorageErrorEnvelope>,
) -> UploadResponse {
    let result = outcome.as_ref().map_or_else(|e| e.kind.as_str(), |_| "ok");
    count("upload", result);
    if let Some(acl) = acl {
        metrics::counter!("cufflink_host_storage_acl_total", "acl" => acl.as_str(), "result" => result)
            .increment(1);
    }
    outcome.unwrap_or_else(UploadResponse::Error)
}

fn headed(outcome: Result<HeadResponse, StorageErrorEnvelope>) -> HeadResponse {
    count(
        "head",
        match &outcome {
            Ok(HeadResponse::NotFound) => "not_found",
            Ok(_) => "ok",
            Err(e) => e.kind.as_str(),
        },
    );
    outcome.unwrap_or_else(HeadResponse::Error)
}

fn upload(
    state: &HostState,
    request: UploadRequest,
) -> Result<UploadResponse, StorageErrorEnvelope> {
    let cap = upload_cap(
        state.app_state.config.storage_max_upload_bytes,
        state.limits.max_guest_len,
    );
    let options = admit(&request, cap)?;
    let storage = state.guest_storage(
        "upload",
        Operation::Write,
        &request.bucket,
        &request.key,
        request.acl,
    )?;
    let UploadRequest {
        bucket, key, body, ..
    } = request;
    state
        .stored(
            "upload",
            storage.upload_to_bucket_with(&bucket, &key, body, &options),
        )
        .map(|stored| UploadResponse::Ok {
            etag: stored.etag,
            size: stored.size,
        })
}

fn head(state: &HostState, request: &HeadRequest) -> Result<HeadResponse, StorageErrorEnvelope> {
    let storage =
        state.guest_storage("head", Operation::Read, &request.bucket, &request.key, None)?;
    state
        .stored(
            "head",
            storage.head_in_bucket(&request.bucket, &request.key),
        )
        .map(|found| {
            found.map_or(HeadResponse::NotFound, |meta| HeadResponse::Found {
                size: meta.size,
                content_type: meta.content_type,
                etag: meta.etag,
                last_modified: Some(
                    meta.last_modified
                        .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
                ),
            })
        })
}

pub const DEFAULT_MAX_UPLOAD_BYTES: usize = 50 * 1024 * 1024;

const ENVELOPE_SLACK: usize = 16 * 1024;

pub fn max_upload_bytes_from_env() -> eyre::Result<usize> {
    max_upload_bytes(std::env::var("HOST_STORAGE_MAX_UPLOAD_BYTES").ok())
}

fn max_upload_bytes(raw: Option<String>) -> eyre::Result<usize> {
    cufflink_db::positive_var(
        "HOST_STORAGE_MAX_UPLOAD_BYTES",
        raw,
        DEFAULT_MAX_UPLOAD_BYTES,
    )
}

pub(crate) fn upload_cap(configured: usize, max_guest_len: usize) -> usize {
    configured.min(max_guest_len.saturating_sub(ENVELOPE_SLACK) / 4 * 3)
}

const DEFAULT_CONTENT_TYPE: &str = "application/octet-stream";

fn admit(request: &UploadRequest, cap: usize) -> Result<UploadOptions, StorageErrorEnvelope> {
    if request.body.len() > cap {
        return Err(error(
            StorageErrorKind::TooLarge,
            format!(
                "upload of {} bytes exceeds the cap of {cap} bytes",
                request.body.len()
            ),
        ));
    }
    let header = |name: &str, value: &str| {
        HeaderValue::from_str(value)
            .map(|_| value.to_string())
            .map_err(|_| {
                error(
                    StorageErrorKind::Denied,
                    format!("{name} is not a header value"),
                )
            })
    };
    let optional = |name: &str, value: &Option<String>| {
        value
            .as_deref()
            .map(|value| header(name, value))
            .transpose()
    };
    Ok(UploadOptions {
        content_type: match request.content_type.trim() {
            "" => DEFAULT_CONTENT_TYPE.to_string(),
            _ => header("content_type", &request.content_type)?,
        },
        content_disposition: optional("content_disposition", &request.content_disposition)?,
        cache_control: optional("cache_control", &request.cache_control)?,
        acl: request.acl,
    })
}

#[cfg(test)]
mod v2_tests {
    use super::*;
    use cufflink_telemetry::testing::{undecided, Lines};

    const MAX: usize = 16;

    fn request(body: &[u8]) -> UploadRequest {
        UploadRequest {
            bucket: "receipts".into(),
            key: "book-1/receipt-2_Acme.pdf".into(),
            content_type: "application/pdf".into(),
            body: body.to_vec(),
            ..Default::default()
        }
    }

    fn refused(request: UploadRequest) -> StorageErrorKind {
        admit(&request, MAX).expect_err("refused").kind
    }

    fn over_the_response_cap(path: &'static str) -> crate::wasm_runtime::budget::CapExceeded {
        HostCaps {
            mode: crate::policy::PolicyMode::Enforce,
            response: 1,
            ..HostCaps::default()
        }
        .response(path, 2)
        .expect_err("over the cap")
    }

    fn warned<T>(call: impl FnOnce() -> T) -> (T, String) {
        undecided();
        let lines = Lines::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(lines.clone())
            .with_ansi(false)
            .finish();
        let answered = tracing::subscriber::with_default(subscriber, call);
        (answered, lines.text())
    }

    #[test]
    fn a_store_error_is_warned_with_its_whole_chain_and_answered_its_outer_text() {
        let failed = eyre::eyre!("connection reset by peer").wrap_err("s3 upload failed for a/b");
        let (answered, line) = warned(|| unstored("upload", HostIoError::Failed(failed)));
        assert_eq!(answered.kind, StorageErrorKind::Backend);
        assert_eq!(answered.message, "s3 upload failed for a/b");
        assert!(
            line.contains(" WARN cufflink::storage: object storage call failed"),
            "{line}"
        );
        assert!(line.contains("op=\"upload\" kind=\"backend\""), "{line}");
        assert!(
            line.contains("error=s3 upload failed for a/b: connection reset by peer"),
            "{line}"
        );
    }

    #[test]
    fn a_call_the_deadline_cut_is_warned_and_answered_as_a_timeout() {
        let (answered, line) = warned(|| {
            unstored(
                "head",
                HostIoError::TimedOut(std::time::Duration::from_secs(30)),
            )
        });
        assert_eq!(answered.kind, StorageErrorKind::Timeout);
        assert_eq!(answered.message, "host call timed out after 30s");
        assert!(line.contains("op=\"head\" kind=\"timeout\""), "{line}");
        assert!(
            line.contains("error=host call timed out after 30s"),
            "{line}"
        );
    }

    #[test]
    fn a_call_its_cancelled_execution_abandoned_is_warned_and_answered_as_a_timeout() {
        let (answered, line) = warned(|| unstored("upload", HostIoError::Cancelled));
        assert_eq!(answered.kind, StorageErrorKind::Timeout);
        assert_eq!(
            answered.message,
            "host call abandoned: the execution was cancelled"
        );
        assert!(line.contains("op=\"upload\" kind=\"timeout\""), "{line}");
        assert!(
            line.contains("error=host call abandoned: the execution was cancelled"),
            "{line}"
        );
    }

    #[test]
    fn a_store_that_is_missing_or_failed_is_warned_and_a_refusal_is_not() {
        let (denied, quiet) = warned(|| {
            unserved(
                "upload",
                &Unserved::Denied(crate::policy::Denied {
                    key: crate::policy::PolicyKey::StorageScope,
                    code: "outside_scope",
                }),
            )
        });
        assert_eq!(denied.kind, StorageErrorKind::Denied);
        assert_eq!(quiet, "");
        let (missing, line) = warned(|| unserved("head", &Unserved::NotConfigured("no store")));
        assert_eq!(missing.kind, StorageErrorKind::NotConfigured);
        assert!(
            line.contains("op=\"head\" kind=\"not_configured\" error=no store"),
            "{line}"
        );
        let failed = eyre::eyre!("credentials unreadable").wrap_err("the bucket's store");
        let (backend, line) = warned(|| unserved("upload", &Unserved::Backend(failed)));
        assert_eq!(backend.kind, StorageErrorKind::Backend);
        assert_eq!(backend.message, "the bucket's store");
        assert!(
            line.contains("error=the bucket's store: credentials unreadable"),
            "{line}"
        );
    }

    #[test]
    fn a_missing_or_refused_read_is_not_warned_and_a_failed_or_cut_one_is() {
        let (missing, quiet) = warned(|| {
            read::<()>(
                "download",
                Err(HostIoError::Failed(Fetch::Missing(eyre::eyre!(
                    "s3 download failed for a/b"
                )))),
            )
        });
        assert!(matches!(
            missing,
            Err(HostIoError::Failed(Fetch::Missing(_)))
        ));
        assert_eq!(quiet, "");
        let over = over_the_response_cap("s3_download");
        let (_, quiet) = warned(|| {
            read::<()>(
                "download",
                Err(HostIoError::Failed(Fetch::Refused(Refused::Cap(over)))),
            )
        });
        assert_eq!(quiet, "");
        let failed = eyre::eyre!("connection reset by peer").wrap_err("s3 download failed for a/b");
        let (failed, line) =
            warned(|| read::<()>("download", Err(HostIoError::Failed(Fetch::Failed(failed)))));
        assert_eq!(
            failed
                .map_err(|ended| ended.to_string())
                .expect_err("failed"),
            "s3 download failed for a/b"
        );
        assert!(line.contains("op=\"download\" kind=\"backend\""), "{line}");
        assert!(
            line.contains("error=s3 download failed for a/b: connection reset by peer"),
            "{line}"
        );
        let (_, line) = warned(|| read::<()>("download", Err(HostIoError::Cancelled)));
        assert!(line.contains("op=\"download\" kind=\"timeout\""), "{line}");
    }

    #[test]
    fn a_call_that_answers_only_its_result_is_warned_when_it_fails_and_quiet_when_it_succeeds() {
        let (deleted, quiet) = warned(|| settled("delete", Ok::<(), _>(())));
        assert_eq!(deleted, Some(()));
        assert_eq!(quiet, "");
        let failed = eyre::eyre!("access denied by the store").wrap_err("s3 delete failed");
        let (deleted, line) = warned(|| settled::<()>("delete", Err(HostIoError::Failed(failed))));
        assert_eq!(deleted, None);
        assert!(line.contains("op=\"delete\" kind=\"backend\""), "{line}");
        assert!(
            line.contains("error=s3 delete failed: access denied by the store"),
            "{line}"
        );
        let (signed, line) = warned(|| {
            settled::<String>(
                "presign_download",
                Err(HostIoError::TimedOut(std::time::Duration::from_secs(9))),
            )
        });
        assert_eq!(signed, None);
        assert!(
            line.contains(
                "op=\"presign_download\" kind=\"timeout\" error=host call timed out after 9s"
            ),
            "{line}"
        );
    }

    #[test]
    fn a_batch_its_response_cap_ended_is_too_large_and_quiet_and_one_cut_or_unwritten_is_warned() {
        let over = over_the_response_cap("s3_download_many");
        let (kind, quiet) = warned(|| {
            batch_ended(&HostIoError::Failed(ChargedJsonError::Capacity(
                Refused::Cap(over),
            )))
        });
        assert_eq!(kind, StorageErrorKind::TooLarge);
        assert_eq!(quiet, "");
        let (kind, line) =
            warned(|| batch_ended(&HostIoError::TimedOut(std::time::Duration::from_secs(9))));
        assert_eq!(kind, StorageErrorKind::Timeout);
        assert!(
            line.contains("op=\"download\" kind=\"timeout\" error=host call timed out after 9s"),
            "{line}"
        );
        let unwritten = serde_json::from_str::<serde_json::Value>("{").expect_err("unwritable");
        let (kind, line) =
            warned(|| batch_ended(&HostIoError::Failed(ChargedJsonError::Syntax(unwritten))));
        assert_eq!(kind, StorageErrorKind::Backend);
        assert!(line.contains("op=\"download\" kind=\"backend\""), "{line}");
    }

    #[test]
    fn an_upload_is_capped() {
        assert!(admit(&request(&[0; MAX]), MAX).is_ok());
        assert!(admit(&request(&[]), MAX).is_ok());
        let refused = admit(&request(&[0; MAX + 1]), MAX).expect_err("refused");
        assert_eq!(refused.kind, StorageErrorKind::TooLarge);
        assert_eq!(
            refused.message,
            "upload of 17 bytes exceeds the cap of 16 bytes"
        );
    }

    #[test]
    fn the_cap_is_what_fits_the_envelope_when_that_is_lower() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(upload_cap(DEFAULT_MAX_UPLOAD_BYTES, 64 * MIB), 50_319_360);
        assert_eq!(upload_cap(MIB, 64 * MIB), MIB);
        assert_eq!(upload_cap(DEFAULT_MAX_UPLOAD_BYTES, MIB), 774_144);
        assert_eq!(upload_cap(DEFAULT_MAX_UPLOAD_BYTES, ENVELOPE_SLACK), 0);
        assert_eq!(upload_cap(DEFAULT_MAX_UPLOAD_BYTES, 0), 0);
        let fits = |body: usize, max_guest_len: usize| {
            let envelope = serde_json::to_vec(&UploadRequest {
                content_disposition: Some(format!("attachment; filename=\"{}\"", "q".repeat(1024))),
                cache_control: Some("private, max-age=60".into()),
                ..request(&vec![0; body])
            })
            .expect("json");
            envelope.len() <= max_guest_len
        };
        let cap = upload_cap(DEFAULT_MAX_UPLOAD_BYTES, MIB);
        assert!(fits(cap, MIB));
        assert!(fits(cap + 1, MIB), "just over the cap is still an envelope");
        assert!(!fits(MIB, MIB));
    }

    #[test]
    fn the_configured_cap_follows_the_environment() {
        assert_eq!(
            max_upload_bytes(None).expect("default"),
            DEFAULT_MAX_UPLOAD_BYTES
        );
        assert_eq!(max_upload_bytes(Some("1024".into())).expect("set"), 1024);
        for bad in ["0", "-1", "lots"] {
            assert!(max_upload_bytes(Some(bad.into())).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_object_is_stored_with_what_it_is_served_with() {
        let served = UploadRequest {
            content_disposition: Some("attachment; filename=\"receipt.pdf\"".into()),
            cache_control: Some("private, max-age=60".into()),
            ..request(b"%PDF")
        };
        assert_eq!(
            admit(&served, MAX),
            Ok(UploadOptions {
                content_type: "application/pdf".into(),
                content_disposition: Some("attachment; filename=\"receipt.pdf\"".into()),
                cache_control: Some("private, max-age=60".into()),
                acl: None,
            })
        );
        for untyped in ["", "  "] {
            let options = admit(
                &UploadRequest {
                    content_type: untyped.into(),
                    ..request(b"%PDF")
                },
                MAX,
            )
            .expect("admitted");
            assert_eq!(
                options,
                UploadOptions::content_type("application/octet-stream")
            );
        }
    }

    #[test]
    fn no_value_can_add_a_header_of_its_own() {
        let injected = "text/html\r\nx-amz-acl: public-read";
        for request in [
            UploadRequest {
                content_type: injected.into(),
                ..request(b"")
            },
            UploadRequest {
                content_type: "text/html\n".into(),
                ..request(b"")
            },
            UploadRequest {
                content_disposition: Some(injected.into()),
                ..request(b"")
            },
            UploadRequest {
                cache_control: Some("no-store\n".into()),
                ..request(b"")
            },
        ] {
            assert_eq!(
                refused(request.clone()),
                StorageErrorKind::Denied,
                "{request:?}"
            );
        }
    }
}

#[cfg(test)]
mod bounded_tests {
    use super::*;
    use crate::policy::PolicyMode;
    use crate::wasm_runtime::budget::testing::{self, MIB};
    use std::time::Duration;

    async fn stored(objects: &[(&str, Vec<u8>)]) -> S3Storage {
        let storage = S3Storage::from_inner(cufflink_storage::in_memory("media"));
        for (key, bytes) in objects {
            storage
                .upload_to_bucket("media", key, bytes.clone(), "application/octet-stream")
                .await
                .expect("stored");
        }
        storage
    }

    fn enforced() -> HostCaps {
        HostCaps {
            mode: PolicyMode::Enforce,
            ..HostCaps::default()
        }
    }

    #[tokio::test]
    async fn an_object_is_read_under_its_reservation_and_a_missing_one_is_told_apart() {
        let storage = stored(&[("a.bin", vec![7; 3 * MIB])]).await;
        let (ledger, mut hold) = testing::hold(64 * MIB);
        let bytes = fetch_object(
            &storage,
            "media",
            "a.bin",
            &mut hold,
            &enforced(),
            "s3_download",
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(bytes, vec![7; 3 * MIB]);
        assert_eq!(ledger.in_use(), 7 * MIB, "the bytes and their base64");
        drop(hold);
        assert_eq!(ledger.in_use(), 0);

        let before = storage
            .download_from_bucket("media", "gone")
            .await
            .expect_err("missing")
            .to_string();
        let (_, mut hold) = testing::hold(64 * MIB);
        match fetch_object(
            &storage,
            "media",
            "gone",
            &mut hold,
            &enforced(),
            "s3_download",
        )
        .await
        {
            Err(Fetch::Missing(e)) => assert_eq!(e.to_string(), before),
            other => panic!(
                "{}",
                other.map_or_else(|e| e.to_string(), |_| "read".into())
            ),
        }
    }

    #[tokio::test]
    async fn an_object_past_the_response_cap_or_the_budget_is_refused_before_it_is_read() {
        let storage = stored(&[("a.bin", vec![1; 4 * MIB])]).await;
        let capped = HostCaps {
            response: 4 * MIB,
            ..enforced()
        };
        let (ledger, mut hold) = testing::hold(64 * MIB);
        assert!(matches!(
            fetch_object(
                &storage,
                "media",
                "a.bin",
                &mut hold,
                &capped,
                "s3_download"
            )
            .await,
            Err(Fetch::Refused(Refused::Cap(_)))
        ));
        assert_eq!(ledger.in_use(), 0);
        let warned = HostCaps {
            mode: PolicyMode::Warn,
            ..capped
        };
        assert!(
            fetch_object(
                &storage,
                "media",
                "a.bin",
                &mut hold,
                &warned,
                "s3_download"
            )
            .await
            .is_ok(),
            "warn counts and reads"
        );
        drop(hold);

        let (ledger, mut hold) = testing::hold(8 * MIB);
        assert!(matches!(
            fetch_object(
                &storage,
                "media",
                "a.bin",
                &mut hold,
                &enforced(),
                "s3_download"
            )
            .await,
            Err(Fetch::Refused(Refused::Budget(_)))
        ));
        assert_eq!(ledger.in_use(), 0);
    }

    #[tokio::test]
    async fn an_attachment_of_25_mib_is_read_under_the_default_caps() {
        let attachment = vec![7; 25 * MIB];
        let storage = stored(&[("leads/7/Café façade.pdf", attachment.clone())]).await;
        let (_ledger, mut hold) = testing::hold(64 * MIB);
        let read = fetch_object(
            &storage,
            "media",
            "leads/7/Café façade.pdf",
            &mut hold,
            &enforced(),
            "s3_download",
        )
        .await;
        assert!(
            read.as_ref().is_ok_and(|bytes| *bytes == attachment),
            "{}",
            read.map_or_else(|e| e.to_string(), |bytes| bytes.len().to_string())
        );
    }

    #[tokio::test]
    async fn a_read_stops_at_the_size_it_was_reserved_for() {
        let chunks = futures_util::stream::iter([
            Ok(bytes::Bytes::from_static(b"abc")),
            Ok(bytes::Bytes::from_static(b"def")),
        ]);
        assert_eq!(
            read_within(Box::pin(chunks), 6).await.expect("fits"),
            b"abcdef"
        );
        let chunks = futures_util::stream::iter([
            Ok(bytes::Bytes::from_static(b"abc")),
            Ok(bytes::Bytes::from_static(b"def")),
        ]);
        assert!(read_within(Box::pin(chunks), 5).await.is_err());
    }

    #[tokio::test]
    async fn fan_out_results_keep_their_order_and_the_envelope_is_unchanged() {
        let results = || {
            vec![
                BatchResult::ok(serde_json::json!({"data_b64": "AQI="})),
                BatchResult::err("storage access denied"),
                BatchResult::ok(serde_json::json!({"data_b64": ""})),
            ]
        };
        let expected = serde_json::to_string(&results()).expect("json");
        let delays = [30u64, 0, 10];
        let fetches = results()
            .into_iter()
            .zip(delays)
            .map(|(result, delay)| async move {
                tokio::time::sleep(Duration::from_millis(delay)).await;
                Ok((result, Hold::none()))
            });
        let (ledger, mut hold) = testing::hold(64 * MIB);
        let caps = enforced();
        let mut text = ResponseText::new(&mut hold, &caps, "s3_download_many");
        write_in_order(fetches, 3, &mut text)
            .await
            .expect("written");
        assert_eq!(text.into_text(), expected);
        assert_eq!(hold.bytes(), ledger.in_use());

        let refused = Refused::Budget(crate::wasm_runtime::budget::Capacity {
            reason: crate::wasm_runtime::budget::Reason::Memory,
            requested: 1,
            holding: 1,
        });
        let fetches = [Ok((BatchResult::err("x"), Hold::none())), Err(refused)]
            .into_iter()
            .map(std::future::ready);
        let mut hold = Hold::none();
        let mut text = ResponseText::new(&mut hold, &caps, "s3_download_many");
        assert!(matches!(
            write_in_order(fetches, 2, &mut text).await,
            Err(ChargedJsonError::Capacity(_))
        ));
    }

    #[test]
    fn response_text_is_held_to_a_cap_smaller_than_its_charge_step() {
        let caps = HostCaps {
            response: 64 * 1024,
            ..enforced()
        };
        let (ledger, mut hold) = testing::hold(64 * MIB);
        let mut text = ResponseText::new(&mut hold, &caps, "s3_download_many");
        text.push(&"x".repeat(64 * 1024)).expect("at the cap");
        assert!(matches!(text.push("x"), Err(Refused::Cap(_))));
        drop(text);
        assert_eq!(hold.bytes(), 64 * 1024);
        assert_eq!(ledger.in_use(), 64 * 1024);
    }
}
