use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime};

use chrono::Local;
use drive_sdk::{Error as DriveError, Node, NodeKind, Revision, Uploaded, media_type};
use fuser::Notifier;
use tokio::select;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use super::{ActiveUpload, PendingEntry, State, invalidate};
use crate::tree::{Changes, local_id};
use crate::uploads::{Record, Target, conflict_name, notify_upload_failure, retry_delay};

const ALIVE_PARENT_TTL: Duration = Duration::from_secs(5);

struct UploadJob {
    id: u64,
    node_key: String,
    record: Record,
    version: u64,
    content_version: u64,
    file: Arc<File>,
    data_path: PathBuf,
    cancel: CancellationToken,
}

/// Background worker that drains the persistent upload queue.
///
/// Waits until each pending file has had no writers for the debounce window,
/// then uploads up to `max_concurrent_uploads` files at a time. When
/// `shutdown` is cancelled, waits for active tasks to unwind so in-flight
/// uploads cancel and dispose cleanly.
pub(super) async fn run_uploads(
    state: Arc<State>,
    notifier: Notifier,
    shutdown: CancellationToken,
) {
    let semaphore = Arc::new(Semaphore::new(state.options.max_concurrent_uploads.max(1)));
    let mut tasks = JoinSet::new();
    loop {
        while tasks.try_join_next().is_some() {}
        if shutdown.is_cancelled() {
            break;
        }
        let next_wake = schedule_ready(&state, &notifier, &semaphore, &shutdown, &mut tasks);
        match next_wake {
            Some(when) => {
                select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = tasks.join_next(), if !tasks.is_empty() => {}
                    _ = state.worker_notify.notified() => {}
                    _ = sleep_until(when) => {}
                }
            }
            None => {
                select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = tasks.join_next(), if !tasks.is_empty() => {}
                    _ = state.worker_notify.notified() => {}
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
}

fn schedule_ready(
    state: &Arc<State>,
    notifier: &Notifier,
    semaphore: &Arc<Semaphore>,
    shutdown: &CancellationToken,
    tasks: &mut JoinSet<()>,
) -> Option<Instant> {
    let now = Instant::now();
    let mut jobs = Vec::new();
    let mut earliest_future: Option<Instant> = None;

    {
        let mut pending = state.pending.lock().unwrap();
        let mut ready_keys = Vec::new();
        for (key, entry) in pending.iter() {
            if entry.writers > 0 || entry.uploading.is_some() {
                continue;
            }
            let Some(when) = entry.ready_at else {
                continue;
            };
            if when <= now {
                ready_keys.push((when, key.clone()));
            } else {
                earliest_future = Some(match earliest_future {
                    Some(existing) => existing.min(when),
                    None => when,
                });
            }
        }
        ready_keys.sort_by_key(|(when, _)| *when);

        for (_, key) in ready_keys {
            let Ok(permit) = semaphore.clone().try_acquire_owned() else {
                break;
            };
            let Some(entry) = pending.get_mut(&key) else {
                continue;
            };
            if entry.writers > 0 || entry.uploading.is_some() {
                continue;
            }
            let job_id = state.next_job_id.fetch_add(1, Relaxed);
            let cancel = shutdown.child_token();
            entry.uploading = Some(ActiveUpload {
                id: job_id,
                cancel: cancel.clone(),
            });
            let data_path = state.queue.data_path(&entry.record.id);
            jobs.push((
                permit,
                UploadJob {
                    id: job_id,
                    node_key: key,
                    record: entry.record.clone(),
                    version: entry.version,
                    content_version: entry.content_version,
                    file: entry.file.clone(),
                    data_path,
                    cancel,
                },
            ));
        }
    }

    for (permit, job) in jobs {
        let state = state.clone();
        let notifier = notifier.clone();
        tasks.spawn(async move {
            upload_one(state, notifier, permit, job).await;
        });
    }

    earliest_future
}

async fn upload_one(
    state: Arc<State>,
    notifier: Notifier,
    permit: OwnedSemaphorePermit,
    job: UploadJob,
) {
    let result = run_job(&state, &notifier, &job).await;
    if let Err(error) = result {
        warn!(id = %job.record.id, %error, "unexpected error in upload worker");
    }
    drop(permit);
    state.worker_notify.notify_one();
}

async fn run_job(
    state: &Arc<State>,
    notifier: &Notifier,
    job: &UploadJob,
) -> Result<(), DriveError> {
    if matches!(job.record.target, Target::Move { .. }) {
        run_move_job(state, notifier, job).await;
        return Ok(());
    }

    // Sync data to disk and read its exact length before uploading.
    let file_for_sync = job.file.clone();
    let size = match spawn_blocking(move || {
        file_for_sync.sync_all()?;
        file_for_sync.metadata().map(|metadata| metadata.len())
    })
    .await
    {
        Ok(Ok(size)) => size,
        Ok(Err(error)) => {
            record_failure(state, job, error.to_string()).await;
            return Ok(());
        }
        Err(error) => {
            record_failure(state, job, error.to_string()).await;
            return Ok(());
        }
    };

    if job.cancel.is_cancelled() {
        clear_uploading(state, &job.node_key, job.id);
        return Ok(());
    }

    let modified = job.record.modified_time();

    // Never upload into a trashed parent folder or onto a trashed file.
    match &job.record.target {
        Target::New { parent, .. } => {
            if parent_is_trashed(state, parent, true).await {
                resolve_missing_parent(state, notifier, job, size, modified).await;
                return Ok(());
            }
        }
        Target::Revision { node, .. } => {
            if matches!(state.drive.node(node).await, Ok(Some(remote)) if remote.trashed) {
                resolve_conflict(state, notifier, job, size, modified).await;
                return Ok(());
            }
        }
        Target::Move { .. } => unreachable!(),
    }

    if job.cancel.is_cancelled() {
        clear_uploading(state, &job.node_key, job.id);
        return Ok(());
    }

    let upload_future = async {
        match &job.record.target {
            Target::New { parent, name } => {
                state
                    .drive
                    .upload_file(
                        parent,
                        name,
                        media_type(name),
                        size,
                        modified,
                        &job.data_path,
                    )
                    .await
            }
            Target::Revision { base_revision, .. } => {
                state
                    .drive
                    .upload_revision(base_revision, size, modified, &job.data_path)
                    .await
            }
            Target::Move { .. } => unreachable!(),
        }
    };

    let outcome = match job.cancel.run_until_cancelled(upload_future).await {
        Some(outcome) => outcome,
        None => {
            debug!(name = job.record.target.name(), "upload cancelled");
            clear_uploading(state, &job.node_key, job.id);
            return Ok(());
        }
    };

    match outcome {
        Ok(uploaded) => {
            finish_upload(state, notifier, job, uploaded, size, modified).await;
        }
        Err(DriveError::Cancelled) => {
            debug!(name = job.record.target.name(), "upload cancelled");
            clear_uploading(state, &job.node_key, job.id);
        }
        Err(DriveError::RevisionConflict | DriveError::NodeMissing)
            if matches!(job.record.target, Target::Revision { .. }) =>
        {
            resolve_conflict(state, notifier, job, size, modified).await;
        }
        Err(DriveError::NameExists) if matches!(job.record.target, Target::New { .. }) => {
            resolve_conflict(state, notifier, job, size, modified).await;
        }
        Err(DriveError::ParentMissing) => {
            resolve_missing_parent(state, notifier, job, size, modified).await;
        }
        Err(error) => {
            record_failure(state, job, error.to_string()).await;
        }
    }
    Ok(())
}

async fn run_move_job(state: &Arc<State>, notifier: &Notifier, job: &UploadJob) {
    let Target::Move {
        node,
        current_parent,
        current_name,
        target_parent,
        target_name,
        ..
    } = &job.record.target
    else {
        return;
    };

    if job.cancel.is_cancelled() {
        clear_uploading(state, &job.node_key, job.id);
        return;
    }

    match state.drive.node(node).await {
        Ok(Some(remote)) if remote.trashed => {
            relocate_trashed_move(state, notifier, job).await;
            return;
        }
        Ok(Some(remote))
            if remote.parent.as_deref() == Some(target_parent.as_str())
                && remote.name.as_deref() == Some(target_name.as_str()) =>
        {
            finish_move(state, notifier, job).await;
            return;
        }
        Ok(Some(_)) | Ok(None) | Err(_) => {}
    }

    if parent_is_trashed(state, target_parent, true).await {
        resolve_move_missing_parent(state, notifier, job).await;
        return;
    }

    let move_future = state.drive.move_node(
        node,
        current_parent,
        current_name,
        target_parent,
        target_name,
    );
    let outcome = match job.cancel.run_until_cancelled(move_future).await {
        Some(outcome) => outcome,
        None => {
            clear_uploading(state, &job.node_key, job.id);
            return;
        }
    };

    match outcome {
        Ok(()) => finish_move(state, notifier, job).await,
        Err(DriveError::Cancelled) => clear_uploading(state, &job.node_key, job.id),
        Err(DriveError::NameExists) => resolve_move_conflict(state, notifier, job).await,
        Err(DriveError::ParentMissing) => {
            match state.drive.node(node).await {
                Ok(Some(remote))
                    if !remote.trashed
                        && remote.parent.as_deref() == Some(target_parent.as_str())
                        && remote.name.as_deref() == Some(target_name.as_str()) =>
                {
                    finish_move(state, notifier, job).await;
                }
                Ok(None) => relocate_trashed_move(state, notifier, job).await,
                Ok(Some(remote)) if remote.trashed => {
                    relocate_trashed_move(state, notifier, job).await;
                }
                Ok(Some(_)) => resolve_move_missing_parent(state, notifier, job).await,
                Err(error) => record_failure(state, job, error.to_string()).await,
            }
        }
        Err(error) => record_failure(state, job, error.to_string()).await,
    }
}

async fn finish_move(state: &Arc<State>, notifier: &Notifier, job: &UploadJob) {
    let mut remove_queue_id = None;
    let mut record_to_save = None;
    let mut changes = Changes::default();

    {
        let mut tree = state.tree.lock().unwrap();
        let mut pending = state.pending.lock().unwrap();
        if let Some(entry) = pending.get(&job.node_key)
            && let Target::Move {
                node,
                base_revision,
                target_parent,
                target_name,
                upload_contents,
                ..
            } = &entry.record.target
        {
            let target_parent = target_parent.clone();
            let target_name = target_name.clone();
            let needs_upload =
                *upload_contents || entry.content_version != job.content_version || entry.writers > 0;
            tree.clear_pending_move(&job.node_key);
            changes.extend(tree.move_entry(&job.node_key, &target_parent, &target_name));
            if !needs_upload && entry.version == job.version {
                let entry = pending.remove(&job.node_key).unwrap();
                remove_queue_id = Some(entry.record.id);
                tree.clear_pending_attrs(&job.node_key);
                if let Some(inode) = tree.inode(&job.node_key) {
                    changes.inodes.push(inode);
                }
            } else {
                let node = node.clone();
                let base_revision = base_revision.clone();
                let entry = pending.get_mut(&job.node_key).unwrap();
                clear_active_if(entry, job.id);
                entry.record.target = Target::Revision {
                    node,
                    base_revision,
                    name: target_name,
                    parent: target_parent,
                };
                entry.record.attempts = 0;
                entry.record.last_error = None;
                entry.notified = false;
                if entry.writers == 0 {
                    entry.ready_at = Some(Instant::now());
                }
                record_to_save = Some(entry.record.clone());
            }
        }
    }

    if let Some(id) = remove_queue_id {
        let queue = state.queue.clone();
        if let Err(error) = spawn_blocking(move || queue.remove(&id)).await {
            warn!(%error, "could not remove completed rename from queue");
        }
    } else if let Some(record) = record_to_save {
        let queue = state.queue.clone();
        if let Err(error) = spawn_blocking(move || queue.save_record(&record)).await {
            warn!(%error, "could not update queue record after rename");
        }
    }

    notify_kernel(notifier, changes).await;
}

async fn resolve_move_conflict(state: &Arc<State>, notifier: &Notifier, job: &UploadJob) {
    let Target::Move {
        target_parent,
        target_name,
        ..
    } = &job.record.target
    else {
        return;
    };
    if parent_is_trashed(state, target_parent, false).await {
        resolve_move_missing_parent(state, notifier, job).await;
        return;
    }
    let candidate = conflict_name(target_name, Local::now());
    let free_name = match state.drive.available_name(target_parent, &candidate).await {
        Ok(name) => name,
        Err(DriveError::ParentMissing) => {
            resolve_move_missing_parent(state, notifier, job).await;
            return;
        }
        Err(error) => {
            record_failure(state, job, error.to_string()).await;
            return;
        }
    };

    let mut record_to_save = None;
    let mut changes = Changes::default();
    {
        let mut tree = state.tree.lock().unwrap();
        let mut pending = state.pending.lock().unwrap();
        if let Some(entry) = pending.get_mut(&job.node_key) {
            clear_active_if(entry, job.id);
            if entry.version == job.version
                && let Target::Move {
                    target_parent,
                    target_name,
                    ..
                } = &mut entry.record.target
            {
                let parent = target_parent.clone();
                *target_name = free_name.clone();
                entry.record.attempts = 0;
                entry.record.last_error = None;
                entry.notified = false;
                entry.ready_at = Some(Instant::now());
                tree.set_pending_move(&job.node_key, &parent, &free_name);
                changes.extend(tree.move_entry(&job.node_key, &parent, &free_name));
                record_to_save = Some(entry.record.clone());
            }
        }
    }

    if let Some(record) = record_to_save {
        let queue = state.queue.clone();
        if let Err(error) = spawn_blocking(move || queue.save_record(&record)).await {
            warn!(%error, "could not save renamed conflict record");
        }
    }
    notify_kernel(notifier, changes).await;
}

async fn resolve_move_missing_parent(state: &Arc<State>, notifier: &Notifier, job: &UploadJob) {
    let target_name = job.record.target.name().to_owned();
    let candidate = conflict_name(&target_name, Local::now());
    let free_name = match state.drive.available_name(&state.root_id, &candidate).await {
        Ok(name) => name,
        Err(error) => {
            record_failure(state, job, error.to_string()).await;
            return;
        }
    };

    let mut record_to_save = None;
    let mut changes = Changes::default();
    {
        let mut tree = state.tree.lock().unwrap();
        let mut pending = state.pending.lock().unwrap();
        if let Some(entry) = pending.get_mut(&job.node_key) {
            clear_active_if(entry, job.id);
            if entry.version == job.version
                && let Target::Move {
                    target_parent,
                    target_name,
                    ..
                } = &mut entry.record.target
            {
                *target_parent = state.root_id.clone();
                *target_name = free_name.clone();
                entry.record.attempts = 0;
                entry.record.last_error = None;
                entry.notified = false;
                entry.ready_at = Some(Instant::now());
                tree.set_pending_move(&job.node_key, &state.root_id, &free_name);
                changes.extend(tree.move_entry(&job.node_key, &state.root_id, &free_name));
                record_to_save = Some(entry.record.clone());
            }
        }
    }

    if let Some(record) = record_to_save {
        let queue = state.queue.clone();
        if let Err(error) = spawn_blocking(move || queue.save_record(&record)).await {
            warn!(%error, "could not save relocated rename record");
        }
    }
    notify_kernel(notifier, changes).await;
}

async fn relocate_trashed_move(state: &Arc<State>, notifier: &Notifier, job: &UploadJob) {
    let file = job.file.clone();
    let size = spawn_blocking(move || file.metadata().map(|meta| meta.len()))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or(0);
    let modified = job.record.modified_time();
    resolve_conflict(state, notifier, job, size, modified).await;
}

async fn finish_upload(
    state: &Arc<State>,
    notifier: &Notifier,
    job: &UploadJob,
    uploaded: Uploaded,
    size: u64,
    modified: Option<SystemTime>,
) {
    // Cache the uploaded bytes first using a reflink/copy so readers can reuse
    // them immediately once the node is bound, without racing with new writers.
    let cache = state.cache.clone();
    let revision_for_cache = uploaded.revision.clone();
    let file_for_cache = job.file.clone();
    if let Err(error) = spawn_blocking(move || cache.store_from(&revision_for_cache, &file_for_cache))
        .await
        .map_err(|error| error.to_string())
        .and_then(|result| result.map_err(|error| error.to_string()))
    {
        warn!(%error, "could not store uploaded file in the download cache");
    }

    let mut remote_node = match state.drive.node(&uploaded.node).await {
        Ok(Some(node)) => normalize_uploaded_node(node, &uploaded, size, modified),
        _ => fallback_node(state, job, &uploaded, size, modified),
    };

    // Confirm the uploaded node and its direct parent were not trashed while
    // the upload was in flight, so the edit can never be dropped into Proton's
    // trash before the later trash event arrives.
    let parent_trashed = parent_is_trashed(state, job.record.target.parent(), false).await;
    if remote_node.trashed || parent_trashed {
        if matches!(job.record.target, Target::New { .. }) {
            let _ = state.drive.trash(&uploaded.node).await;
            resolve_missing_parent(state, notifier, job, size, modified).await;
        } else {
            resolve_conflict(state, notifier, job, size, modified).await;
        }
        return;
    }

    let mut trash_orphan = None;
    let mut remove_queue_id = None;
    let mut record_to_save = None;
    let mut wake_worker = false;
    let mut changes = Changes::default();

    let found = {
        let mut tree = state.tree.lock().unwrap();
        let mut pending = state.pending.lock().unwrap();
        if let Some(entry) = pending.get(&job.node_key) {
            let content_changed =
                entry.content_version != job.content_version || entry.writers > 0;
            match &job.record.target {
                Target::New {
                    parent: uploaded_parent,
                    name: uploaded_name,
                } => {
                    let desired_parent = entry.record.target.parent().to_owned();
                    let desired_name = entry.record.target.name().to_owned();
                    let moved = desired_parent != *uploaded_parent
                        || desired_name != *uploaded_name;

                    if moved && desired_parent != *uploaded_parent && tree.inode(uploaded_parent).is_none() {
                        // A remote trash event removed the old parent folder
                        // and already relocated this queue entry while the
                        // upload finished. Trash the orphaned upload and let
                        // the relocated entry upload to its new parent.
                        if let Some(entry) = pending.get_mut(&job.node_key) {
                            clear_active_if(entry, job.id);
                        }
                        trash_orphan = Some(uploaded.node.clone());
                        wake_worker = true;
                    } else if !moved && !content_changed && entry.version == job.version {
                        let entry = pending.remove(&job.node_key).unwrap();
                        remove_queue_id = Some(entry.record.id);
                        changes.extend(tree.bind(&job.node_key, remote_node));
                    } else if moved {
                        // The local file was renamed or moved while this upload
                        // finished. Bind the inode at the desired path and queue
                        // a server-side move so the rename is never lost.
                        let mut entry = pending.remove(&job.node_key).unwrap();
                        entry.uploading = None;
                        entry.record.attempts = 0;
                        entry.record.last_error = None;
                        entry.notified = false;
                        let current_size = tree
                            .pending_attrs(&job.node_key)
                            .map(|attrs| attrs.size)
                            .unwrap_or(size);
                        let current_modified = entry
                            .record
                            .modified_time()
                            .unwrap_or_else(SystemTime::now);

                        remote_node.parent = Some(desired_parent.clone());
                        remote_node.name = Some(desired_name.clone());
                        tree.set_pending_move(&uploaded.node, &desired_parent, &desired_name);
                        changes.extend(tree.bind(&job.node_key, remote_node));
                        if content_changed {
                            tree.set_pending_attrs(
                                &uploaded.node,
                                current_size,
                                current_modified,
                            );
                        }
                        entry.record.target = Target::Move {
                            node: uploaded.node.clone(),
                            base_revision: uploaded.revision.clone(),
                            current_parent: uploaded_parent.clone(),
                            current_name: uploaded_name.clone(),
                            target_parent: desired_parent,
                            target_name: desired_name,
                            upload_contents: content_changed,
                        };
                        if entry.writers == 0 {
                            entry.ready_at = Some(Instant::now());
                            wake_worker = true;
                        }
                        record_to_save = Some(entry.record.clone());
                        pending.insert(uploaded.node.clone(), entry);
                    } else {
                        // Reopened or edited again before this upload finished.
                        let mut entry = pending.remove(&job.node_key).unwrap();
                        entry.uploading = None;
                        entry.record.attempts = 0;
                        entry.record.last_error = None;
                        entry.notified = false;
                        let current_size = tree
                            .pending_attrs(&job.node_key)
                            .map(|attrs| attrs.size)
                            .unwrap_or(size);
                        let current_modified = entry
                            .record
                            .modified_time()
                            .unwrap_or_else(SystemTime::now);
                        entry.record.target = Target::Revision {
                            node: uploaded.node.clone(),
                            base_revision: uploaded.revision.clone(),
                            name: desired_name,
                            parent: desired_parent,
                        };
                        changes.extend(tree.bind(&job.node_key, remote_node));
                        tree.set_pending_attrs(&uploaded.node, current_size, current_modified);
                        record_to_save = Some(entry.record.clone());
                        pending.insert(uploaded.node.clone(), entry);
                    }
                }
                Target::Revision { .. } => {
                    let desired_parent = entry.record.target.parent().to_owned();
                    let desired_name = entry.record.target.name().to_owned();
                    remote_node.parent = Some(desired_parent.clone());
                    remote_node.name = Some(desired_name.clone());

                    if !content_changed && entry.version == job.version {
                        let entry = pending.remove(&job.node_key).unwrap();
                        remove_queue_id = Some(entry.record.id);
                        tree.clear_pending_attrs(&job.node_key);
                        changes.extend(tree.upsert(remote_node));
                    } else {
                        let mut entry = pending.remove(&job.node_key).unwrap();
                        entry.uploading = None;
                        entry.record.attempts = 0;
                        entry.record.last_error = None;
                        entry.notified = false;
                        let current_size = tree
                            .pending_attrs(&job.node_key)
                            .map(|attrs| attrs.size)
                            .unwrap_or(size);
                        let current_modified = entry
                            .record
                            .modified_time()
                            .unwrap_or_else(SystemTime::now);
                        entry.record.target = Target::Revision {
                            node: uploaded.node.clone(),
                            base_revision: uploaded.revision.clone(),
                            name: desired_name,
                            parent: desired_parent,
                        };
                        changes.extend(tree.upsert(remote_node));
                        tree.set_pending_attrs(&uploaded.node, current_size, current_modified);
                        record_to_save = Some(entry.record.clone());
                        pending.insert(job.node_key.clone(), entry);
                    }
                }
                Target::Move { .. } => unreachable!(),
            }
            true
        } else {
            if matches!(job.record.target, Target::New { .. }) {
                trash_orphan = Some(uploaded.node.clone());
            }
            false
        }
    };

    if let Some(node_id) = trash_orphan {
        let _ = state.drive.trash(&node_id).await;
    }
    if !found {
        return;
    }

    if let Some(id) = remove_queue_id {
        let queue = state.queue.clone();
        if let Err(error) = spawn_blocking(move || queue.remove(&id)).await {
            warn!(%error, "could not remove completed upload from queue");
        }
    } else if let Some(record) = record_to_save {
        let queue = state.queue.clone();
        if let Err(error) = spawn_blocking(move || queue.save_record(&record)).await {
            warn!(%error, "could not update queue record after concurrent edit");
        }
    }

    if wake_worker {
        state.worker_notify.notify_one();
    }
    notify_kernel(notifier, changes).await;
}

/// Ensure a fetched node carries the exact revision we just uploaded.
///
/// The Proton library's metadata cache or read-after-write lag can return the
/// previous active revision right after an upload. Keeping that stale id would
/// bypass the cached upload bytes and cause the next edit to conflict.
fn normalize_uploaded_node(
    mut node: Node,
    uploaded: &Uploaded,
    size: u64,
    modified: Option<SystemTime>,
) -> Node {
    match &mut node.kind {
        NodeKind::File(revision) => {
            if revision.id != uploaded.revision {
                revision.id = uploaded.revision.clone();
                revision.claimed_size = Some(size);
                revision.storage_size = size;
                if let Some(time) = modified {
                    revision.modified = Some(time);
                }
            } else {
                if revision.claimed_size.is_none() {
                    revision.claimed_size = Some(size);
                }
                if revision.modified.is_none() {
                    revision.modified = modified;
                }
            }
        }
        NodeKind::Folder => {
            node.kind = NodeKind::File(Revision {
                id: uploaded.revision.clone(),
                claimed_size: Some(size),
                storage_size: size,
                modified,
            });
        }
    }
    node
}

/// Return true if `parent_id` is explicitly trashed on Proton Drive.
///
/// Only checks the direct parent and caches active folders for a short window
/// so uploading many files into a nested folder does not multiply metadata
/// requests. Unreadable or missing lookups (`Ok(None)`) and network errors
/// return false so the upload itself decides whether the parent is gone.
async fn parent_is_trashed(state: &State, parent_id: &str, use_cache: bool) -> bool {
    if parent_id == state.root_id {
        return false;
    }
    if use_cache {
        let now = Instant::now();
        let cached = state
            .alive_parents
            .lock()
            .unwrap()
            .get(parent_id)
            .is_some_and(|until| *until > now);
        if cached {
            return false;
        }
    }
    match state.drive.node(parent_id).await {
        Ok(Some(node)) if node.trashed => {
            state.alive_parents.lock().unwrap().remove(parent_id);
            true
        }
        Ok(Some(_)) => {
            let now = Instant::now();
            let mut cache = state.alive_parents.lock().unwrap();
            cache.retain(|_, until| *until > now);
            cache.insert(parent_id.to_owned(), now + ALIVE_PARENT_TTL);
            false
        }
        Ok(None) | Err(_) => false,
    }
}

async fn resolve_conflict(
    state: &Arc<State>,
    notifier: &Notifier,
    job: &UploadJob,
    size: u64,
    modified: Option<SystemTime>,
) {
    let parent = job.record.target.parent().to_owned();
    if parent_is_trashed(state, &parent, false).await {
        resolve_missing_parent(state, notifier, job, size, modified).await;
        return;
    }

    let original_name = job.record.target.name().to_owned();
    let candidate = conflict_name(&original_name, Local::now());
    let free_name = match state.drive.available_name(&parent, &candidate).await {
        Ok(name) => name,
        Err(DriveError::ParentMissing) => {
            resolve_missing_parent(state, notifier, job, size, modified).await;
            return;
        }
        Err(error) => {
            record_failure(state, job, error.to_string()).await;
            return;
        }
    };

    warn!(
        original = %original_name,
        conflict = %free_name,
        "file conflicted with Proton Drive; uploading local version as a conflict copy"
    );

    let record_to_save;
    let mut refresh_remote_node = None;
    let mut changes = Changes::default();

    {
        let mut tree = state.tree.lock().unwrap();
        let mut pending = state.pending.lock().unwrap();
        let Some(current) = pending.get(&job.node_key) else {
            return;
        };
        if current.version != job.version || current.writers > 0 {
            if let Some(entry) = pending.get_mut(&job.node_key) {
                clear_active_if(entry, job.id);
            }
            return;
        }
        let mut entry = pending.remove(&job.node_key).unwrap();
        entry.uploading = None;
        entry.record.attempts = 0;
        entry.record.last_error = None;
        entry.notified = false;
        entry.ready_at = Some(Instant::now());

        match &job.record.target {
            Target::New { .. } => {
                entry.record.target = Target::New {
                    parent: parent.clone(),
                    name: free_name.clone(),
                };
                changes.extend(tree.move_entry(&job.node_key, &parent, &free_name));
                // Drop the parent listing so the conflicting remote file at the
                // original name appears on the next lookup or readdir.
                if let Some(parent_inode) = tree.inode(&parent) {
                    tree.listings.remove(&parent_inode);
                    changes.entries.push((parent_inode, original_name));
                }
                record_to_save = entry.record.clone();
                pending.insert(job.node_key.clone(), entry);
            }
            Target::Revision { node, .. } | Target::Move { node, .. } => {
                tree.clear_pending_attrs(node);
                tree.clear_pending_move(node);
                if let Some(inode) = tree.inode(node) {
                    changes.inodes.push(inode);
                }
                let modified_time = modified.unwrap_or_else(SystemTime::now);
                let queue_id = entry.record.id.clone();
                entry.record.target = Target::New {
                    parent: parent.clone(),
                    name: free_name.clone(),
                };
                let (_, local_changes) =
                    tree.insert_local(&queue_id, &parent, &free_name, size, modified_time);
                changes.extend(local_changes);
                record_to_save = entry.record.clone();
                pending.insert(local_id(&queue_id), entry);
                refresh_remote_node = Some(node.clone());
            }
        }
    }

    let queue = state.queue.clone();
    if let Err(error) = spawn_blocking(move || queue.save_record(&record_to_save)).await {
        warn!(%error, "could not save conflict copy record");
    }

    if let Some(node_id) = refresh_remote_node {
        match state.drive.node(&node_id).await {
            Ok(Some(fresh)) => {
                let mut tree = state.tree.lock().unwrap();
                changes.extend(tree.upsert(fresh));
            }
            Ok(None) => {
                let mut tree = state.tree.lock().unwrap();
                changes.extend(tree.remove(&node_id));
            }
            Err(_) => {}
        }
    }

    notify_kernel(notifier, changes).await;
}

async fn resolve_missing_parent(
    state: &Arc<State>,
    notifier: &Notifier,
    job: &UploadJob,
    size: u64,
    modified: Option<SystemTime>,
) {
    let original_name = job.record.target.name().to_owned();
    let old_parent = job.record.target.parent().to_owned();
    warn!(
        name = %original_name,
        parent = %old_parent,
        "parent folder disappeared on Proton Drive; uploading conflict copy to My Files"
    );

    let candidate = conflict_name(&original_name, Local::now());
    let free_name = match state.drive.available_name(&state.root_id, &candidate).await {
        Ok(name) => name,
        Err(error) => {
            record_failure(state, job, error.to_string()).await;
            return;
        }
    };

    let record_to_save;
    let mut changes = Changes::default();
    {
        let mut tree = state.tree.lock().unwrap();
        let mut pending = state.pending.lock().unwrap();
        let Some(current) = pending.get(&job.node_key) else {
            return;
        };
        if current.version != job.version || current.writers > 0 {
            if let Some(entry) = pending.get_mut(&job.node_key) {
                clear_active_if(entry, job.id);
            }
            return;
        }
        let mut entry = pending.remove(&job.node_key).unwrap();
        entry.uploading = None;
        entry.record.attempts = 0;
        entry.record.last_error = None;
        entry.notified = false;
        entry.ready_at = Some(Instant::now());
        let root_id = state.root_id.clone();

        match &job.record.target {
            Target::New { .. } => {
                entry.record.target = Target::New {
                    parent: root_id.clone(),
                    name: free_name.clone(),
                };
                changes.extend(tree.move_entry(&job.node_key, &root_id, &free_name));
                record_to_save = entry.record.clone();
                pending.insert(job.node_key.clone(), entry);
            }
            Target::Revision { node, .. } | Target::Move { node, .. } => {
                tree.clear_pending_attrs(node);
                tree.clear_pending_move(node);
                let modified_time = modified.unwrap_or_else(SystemTime::now);
                let queue_id = entry.record.id.clone();
                entry.record.target = Target::New {
                    parent: root_id.clone(),
                    name: free_name.clone(),
                };
                let (_, local_changes) =
                    tree.insert_local(&queue_id, &root_id, &free_name, size, modified_time);
                changes.extend(local_changes);
                record_to_save = entry.record.clone();
                pending.insert(local_id(&queue_id), entry);
            }
        }
    }

    let queue = state.queue.clone();
    if let Err(error) = spawn_blocking(move || queue.save_record(&record_to_save)).await {
        warn!(%error, "could not save relocated conflict copy record");
    }

    notify_kernel(notifier, changes).await;
}

async fn record_failure(state: &Arc<State>, job: &UploadJob, error: String) {
    let name = job.record.target.name().to_owned();
    warn!(%name, %error, "upload failed; will retry");

    let mut record_to_save = None;
    let mut notify_now = false;
    {
        let mut pending = state.pending.lock().unwrap();
        if let Some(entry) = pending.get_mut(&job.node_key) {
            clear_active_if(entry, job.id);
            if entry.version == job.version {
                entry.record.attempts = entry.record.attempts.saturating_add(1);
                entry.record.last_error = Some(error.clone());
                let wait = retry_delay(
                    state.options.retry_base,
                    state.options.retry_max,
                    entry.record.attempts,
                );
                entry.ready_at = Some(Instant::now() + wait);
                if entry.record.attempts >= state.options.notify_after && !entry.notified {
                    entry.notified = true;
                    notify_now = true;
                }
                record_to_save = Some(entry.record.clone());
            }
        }
    }

    if let Some(record) = record_to_save {
        let queue = state.queue.clone();
        if let Err(save_error) = spawn_blocking(move || queue.save_record(&record)).await {
            warn!(error = %save_error, "could not persist upload failure state");
        }
    }

    if notify_now {
        let notify_name = name;
        let notify_error = error;
        spawn_blocking(move || notify_upload_failure(&notify_name, &notify_error));
    }
}

fn clear_active_if(entry: &mut PendingEntry, job_id: u64) {
    if entry
        .uploading
        .as_ref()
        .is_some_and(|active| active.id == job_id)
    {
        entry.uploading = None;
    }
}

fn clear_uploading(state: &State, node_key: &str, job_id: u64) {
    if let Some(entry) = state.pending.lock().unwrap().get_mut(node_key) {
        clear_active_if(entry, job_id);
    }
}

fn fallback_node(
    state: &State,
    job: &UploadJob,
    uploaded: &Uploaded,
    size: u64,
    modified: Option<SystemTime>,
) -> Node {
    let now = modified.unwrap_or_else(SystemTime::now);
    Node {
        id: uploaded.node.clone(),
        parent: Some(job.record.target.parent().to_owned()),
        name: Some(job.record.target.name().to_owned()),
        event_scope: state.root_scope.clone(),
        created: now,
        trashed: false,
        kind: NodeKind::File(Revision {
            id: uploaded.revision.clone(),
            claimed_size: Some(size),
            storage_size: size,
            modified,
        }),
    }
}

async fn notify_kernel(notifier: &Notifier, changes: Changes) {
    if changes.entries.is_empty() && changes.inodes.is_empty() {
        return;
    }
    let sender = notifier.clone();
    let _ = spawn_blocking(move || invalidate(&sender, changes)).await;
}
