//! The registry of exports a process runs and remembers, and the task that runs
//! each. The parent module documents the contract.
//!
//! The registry is in memory and nothing in it is written to the datastore. At
//! most one export runs at a time. An export owns its read transaction for the
//! whole of its run and releases it at one place, after the work has finished,
//! been stopped by a cancel or the lease, or been cut off when it would not stop,
//! so no outcome leaves a snapshot held.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use common::time::{Instant, timeout, timeout_at};
use futures::StreamExt;
use serde::Serialize;
use surrealdb_core::kvs::Datastore;
use surrealdb_kvs::TransactionType;
use surrealdb_types::Datetime;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::object::{
	Export, Failure, Progress, Retry, Secrets, Sink, Written, chunk_key, manifest_key,
};
use super::{MAX_CHUNKS, MAX_MANIFEST_BYTES, RETAIN_FOR, RETAINED};

/// What an export is asked to be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Spec {
	/// The id the caller chose.
	pub(super) id: String,
	/// The size a chunk closes at.
	pub(super) chunk_bytes: usize,
	/// Whether the datastore's history is dropped in favour of each key's latest value.
	pub(super) latest_only: bool,
}

/// What a started export needs besides what it is asked to be.
pub(super) struct Plan {
	/// The datastore whose keyspace is exported.
	pub(super) datastore: Arc<Datastore>,
	/// Where the objects go.
	pub(super) sink: Arc<dyn Sink>,
	/// The destination, redacted, as the status shows it.
	pub(super) destination: String,
	/// What no message may repeat.
	pub(super) secrets: Secrets,
	/// When the lease began: when the start that asked for the export was
	/// accepted, before it probed the datastore and opened the destination.
	pub(super) began: Instant,
	/// How long the export may run, from `began`.
	pub(super) lease: Duration,
	/// How an upload that fails is tried again.
	pub(super) retry: Retry,
	/// How long the export spends winding down if it ends without finishing,
	/// from when it is stopped or its work ends: waiting for a stopped export's
	/// requests to end (at most half of it), closing its transaction and removing
	/// what it wrote share this window.
	pub(super) wind_down: Duration,
	/// How long a cancel waits for the export to wind down before it reports the
	/// export still running. The export is stopped at once when asked and its
	/// wind-down is bounded by `wind_down`, so a wait of `wind_down` and a grace
	/// for the scheduling between them sees every export end.
	pub(super) cancel_wait: Duration,
}

/// Where an export is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum State {
	Running,
	Finished,
	Failed,
	Cancelled,
}

/// How an export ended.
#[derive(Debug)]
pub(super) enum Outcome {
	/// The manifest was written, at this key.
	Finished(String),
	/// The export failed, with this message.
	Failed(String),
	/// The caller cancelled it.
	Cancelled,
}

/// What `GET` reports.
#[derive(Clone, Debug, Serialize)]
pub(super) struct Report {
	pub(super) export_id: String,
	pub(super) state: State,
	pub(super) chunk_bytes: usize,
	pub(super) latest_only: bool,
	pub(super) keys: u64,
	pub(super) chunks: u64,
	pub(super) bytes: u64,
	pub(super) destination: String,
	pub(super) manifest_key: Option<String>,
	pub(super) error: Option<String>,
	pub(super) started_at: String,
	pub(super) finished_at: Option<String>,
}

/// An export the process holds.
pub(super) struct Job {
	spec: Spec,
	destination: String,
	started_at: String,
	status: Mutex<Status>,
	cancel: CancellationToken,
	/// How long a cancel waits for the export to wind down.
	cancel_wait: Duration,
	/// Becomes `true` once the export has wound down: its snapshot is released
	/// and its status is final.
	wound_down: watch::Sender<bool>,
}

#[derive(Debug)]
struct Status {
	state: State,
	progress: Progress,
	manifest_key: Option<String>,
	error: Option<String>,
	finished_at: Option<String>,
}

impl Job {
	fn new(
		spec: Spec,
		destination: String,
		cancel_wait: Duration,
		cancel: CancellationToken,
	) -> Self {
		Self {
			spec,
			destination,
			cancel_wait,
			cancel,
			started_at: Datetime::now().to_string(),
			status: Mutex::new(Status {
				state: State::Running,
				progress: Progress::default(),
				manifest_key: None,
				error: None,
				finished_at: None,
			}),
			wound_down: watch::Sender::new(false),
		}
	}

	fn status(&self) -> MutexGuard<'_, Status> {
		self.status.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// The job's status as `GET` reports it.
	pub(super) fn report(&self) -> Report {
		let status = self.status();
		Report {
			export_id: self.spec.id.clone(),
			state: status.state,
			chunk_bytes: self.spec.chunk_bytes,
			latest_only: self.spec.latest_only,
			keys: status.progress.keys,
			chunks: status.progress.chunks,
			bytes: status.progress.bytes,
			destination: self.destination.clone(),
			manifest_key: status.manifest_key.clone(),
			error: status.error.clone(),
			started_at: self.started_at.clone(),
			finished_at: status.finished_at.clone(),
		}
	}

	/// Asks the export to stop, and waits for it to have released its snapshot
	/// and settled its status, for up to the plan's `cancel_wait`. Returns
	/// whether it has.
	pub(super) async fn cancel(&self) -> bool {
		self.cancel.cancel();
		let mut wound_down = self.wound_down.subscribe();
		matches!(timeout(self.cancel_wait, wound_down.wait_for(|done| *done)).await, Ok(Ok(_)))
	}

	fn record(&self, progress: Progress) {
		self.status().progress = progress;
	}
}

/// What a request to start an export finds.
pub(super) enum Start {
	/// A new export is running.
	Created(Arc<Job>),
	/// The export this process already holds under the id, for the same request.
	Existing(Arc<Job>),
	/// Another export is running, under this id.
	Busy(String),
	/// The id belongs to an export with a different request.
	Mismatch,
	/// The server is stopping, and starts no export.
	ShuttingDown,
}

/// The server's hold on the exports its routes start, so that it can end them
/// before it closes the datastore they read.
///
/// An export runs in a task of its own that no connection holds open, so a
/// server that stops serving would otherwise close the datastore under its open
/// snapshot, and the runtime would then drop it without releasing the snapshot,
/// aborting its upload or removing what it wrote. Every export started under a
/// [`Shutdown`] is cancelled when its token is, and [`Shutdown::wind_down`]
/// waits for each to have wound down. Once the token is cancelled no export
/// starts under the hold, so none can begin after the wind-down has looked.
///
/// A hold made with [`Default`] has a token of its own, which only
/// [`Shutdown::wind_down`] cancels.
#[derive(Clone, Default)]
pub struct Shutdown {
	token: CancellationToken,
	jobs: Arc<Mutex<Vec<Arc<Job>>>>,
}

impl Shutdown {
	/// A hold whose exports are cancelled when `parent` is.
	pub fn new(parent: &CancellationToken) -> Self {
		Self {
			token: parent.child_token(),
			jobs: Arc::default(),
		}
	}

	fn jobs(&self) -> MutexGuard<'_, Vec<Arc<Job>>> {
		self.jobs.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// Cancels every export started under this hold without waiting for any to
	/// wind down, and refuses every start from here on.
	///
	/// The token is cancelled under the lock a start adopts its export under, so
	/// an export either is among those cancelled here or never starts.
	pub fn cancel(&self) {
		let _jobs = self.jobs();
		self.token.cancel();
	}

	/// Whether the hold has been cancelled, after which no export starts.
	pub fn is_stopping(&self) -> bool {
		self.token.is_cancelled()
	}

	/// Waits until the hold is cancelled.
	pub async fn stopped(&self) {
		self.token.cancelled().await;
	}

	/// Cancels every export started under this hold, and waits for each to have
	/// released its snapshot and settled its status, at most as long as a cancel
	/// of it waits.
	///
	/// The token is cancelled under the lock a start adopts its export under, so
	/// an export either is among those waited for here or never starts. The
	/// exports are kept until they have wound down, so a second call, one that
	/// follows a call that was cut short, or one that follows
	/// [`cancel`](Self::cancel), waits for them too.
	pub async fn wind_down(&self) {
		let jobs = {
			let jobs = self.jobs();
			self.token.cancel();
			jobs.clone()
		};
		for job in &jobs {
			if !job.cancel().await {
				warn!(
					export_id = job.spec.id,
					"kvexport did not wind down before the server stopped"
				);
			}
		}
		self.jobs().retain(|held| !*held.wound_down.borrow());
	}

	/// How many exports the hold keeps.
	#[cfg(test)]
	pub(super) fn held(&self) -> usize {
		self.jobs().len()
	}
}

/// The exports a process holds.
#[derive(Default)]
pub(super) struct Jobs {
	registry: Mutex<Registry>,
}

#[derive(Default)]
struct Registry {
	/// The id of the export that is running.
	running: Option<String>,
	jobs: HashMap<String, Arc<Job>>,
	/// The ended exports, oldest first, with when each ended.
	ended: VecDeque<(String, Instant)>,
}

impl Registry {
	/// What the id and the request find among the exports held, or `None` when
	/// a new one may start.
	fn find(&self, spec: &Spec) -> Option<Start> {
		if let Some(held) = self.jobs.get(&spec.id) {
			return Some(if held.spec == *spec {
				Start::Existing(Arc::clone(held))
			} else {
				Start::Mismatch
			});
		}
		self.running.clone().map(Start::Busy)
	}

	/// Forgets the ended exports that are too old, and the oldest of those beyond
	/// the count kept.
	fn prune(&mut self, now: Instant) {
		while let Some((id, ended)) = self.ended.front() {
			let expired = now.saturating_duration_since(*ended) >= RETAIN_FOR;
			if !expired && self.ended.len() <= RETAINED {
				break;
			}
			let id = id.clone();
			self.jobs.remove(&id);
			self.ended.pop_front();
		}
	}
}

impl Jobs {
	fn registry(&self) -> MutexGuard<'_, Registry> {
		self.registry.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// What the request would find, without starting anything: the export held
	/// under its id, the one that is running, or `None` when a new one may start.
	pub(super) fn find(&self, spec: &Spec) -> Option<Start> {
		let mut registry = self.registry();
		registry.prune(Instant::now());
		registry.find(spec)
	}

	/// The export held under `id`.
	pub(super) fn get(&self, id: &str) -> Option<Arc<Job>> {
		let mut registry = self.registry();
		registry.prune(Instant::now());
		registry.jobs.get(id).cloned()
	}

	/// Starts the export `spec` describes, unless the id, a running export or a
	/// server that is stopping stands in the way. The check and the start are one
	/// step, so two requests that race for the one place cannot both have it. An
	/// export started under `shutdown` is cancelled when it is, and none starts
	/// once it has been.
	pub(super) fn start(
		self: &Arc<Self>,
		spec: Spec,
		plan: Plan,
		shutdown: Option<&Shutdown>,
	) -> Start {
		let job = {
			let mut registry = self.registry();
			registry.prune(Instant::now());
			if let Some(found) = registry.find(&spec) {
				return found;
			}
			// Held across the check and the adoption, so a wind-down either sees
			// this export or has refused it.
			let mut held = shutdown.map(|held| (held, held.jobs()));
			if held.as_ref().is_some_and(|(held, _)| held.token.is_cancelled()) {
				return Start::ShuttingDown;
			}
			let cancel = held
				.as_ref()
				.map_or_else(CancellationToken::new, |(held, _)| held.token.child_token());
			let job = Arc::new(Job::new(spec, plan.destination.clone(), plan.cancel_wait, cancel));
			if let Some((_, jobs)) = held.as_mut() {
				jobs.retain(|held| !*held.wound_down.borrow());
				jobs.push(Arc::clone(&job));
			}
			drop(held);
			registry.running = Some(job.spec.id.clone());
			registry.jobs.insert(job.spec.id.clone(), Arc::clone(&job));
			job
		};
		info!(export_id = job.spec.id, chunk_bytes = job.spec.chunk_bytes, "kvexport started");
		tokio::spawn(run(Arc::clone(self), Arc::clone(&job), plan));
		Start::Created(job)
	}

	/// Settles `job`'s status, frees the place it held and wakes whoever waits
	/// for it to wind down.
	fn end(&self, job: &Job, outcome: Outcome) {
		{
			let mut registry = self.registry();
			{
				let mut status = job.status();
				match outcome {
					Outcome::Finished(key) => {
						status.state = State::Finished;
						status.manifest_key = Some(key);
					}
					Outcome::Failed(message) => {
						status.state = State::Failed;
						status.error = Some(message);
					}
					Outcome::Cancelled => status.state = State::Cancelled,
				}
				status.finished_at = Some(Datetime::now().to_string());
			}
			if registry.running.as_deref() == Some(job.spec.id.as_str()) {
				registry.running = None;
			}
			registry.ended.push_back((job.spec.id.clone(), Instant::now()));
			registry.prune(Instant::now());
		}
		job.wound_down.send_replace(true);
	}
}

/// Ends the export as failed if its task is dropped before it ends: a panic, or
/// a runtime that is shutting down.
struct Ending {
	jobs: Arc<Jobs>,
	job: Arc<Job>,
	ended: bool,
}

impl Drop for Ending {
	fn drop(&mut self) {
		if !self.ended {
			self.jobs.end(&self.job, Outcome::Failed("the export was interrupted".to_owned()));
		}
	}
}

/// How many objects are removed at once when an export that did not finish
/// removes the chunks it wrote.
const REMOVALS: usize = 16;

/// Runs an export to the end.
async fn run(jobs: Arc<Jobs>, job: Arc<Job>, plan: Plan) {
	let mut ending = Ending {
		jobs: Arc::clone(&jobs),
		job: Arc::clone(&job),
		ended: false,
	};
	let outcome = execute(&job, &plan).await;
	match &outcome {
		Outcome::Finished(_) => info!(export_id = job.spec.id, "kvexport finished"),
		Outcome::Failed(message) => {
			warn!(export_id = job.spec.id, error = %message, "kvexport failed");
		}
		Outcome::Cancelled => info!(export_id = job.spec.id, "kvexport cancelled"),
	}
	ending.ended = true;
	jobs.end(&job, outcome);
}

/// The message of an export that ran out of its lease.
fn lease_message(plan: &Plan) -> String {
	format!("the export ran for longer than its lease of {:?}", plan.lease)
}

/// What stopped an export before its work ended.
#[derive(Clone, Copy, Debug)]
enum Stop {
	/// The caller cancelled it, or the server is stopping.
	Cancelled,
	/// It ran out of its lease.
	Lease,
}

/// How an export's work ended.
enum Ended {
	/// The work returned of itself.
	Ran(Result<String, Failure>),
	/// The work was stopped. It returned this once its requests had ended, or
	/// `None` when it had not within half the wind-down window and was dropped.
	Stopped(Stop, Option<Result<String, Failure>>),
}

/// Opens the snapshot, reads it and writes it out, within the lease, until the
/// caller cancels. The lease began before the snapshot is opened, so a source
/// that stalls while opening one ends the export like any other stall, and a
/// cancel ends it there too.
///
/// Once the snapshot is open, a cancel or the end of the lease stops the work
/// through its stop token rather than by dropping it, and the work is awaited
/// until it returns, so that no request it made to the destination can still
/// complete once the export has removed what it wrote and reported itself wound
/// down. A stopped export that has not returned within half the wind-down window
/// is dropped: a request that was then in flight, if it has stalled, may still
/// complete after the export has ended. The read transaction is released here
/// whatever the outcome, and the objects an export that did not finish left are
/// removed. Waiting for a stopped export, closing the transaction and the removal
/// share the plan's wind-down window, which starts when the work is stopped or
/// ends.
async fn execute(job: &Job, plan: &Plan) -> Outcome {
	// The lease began when the start was accepted, so the export has what its
	// start left of it. A lease already spent fails the export before any work,
	// which a timeout that polls a ready future first would not do. The
	// configuration bounds the lease, but a deadline past what the clock can
	// hold is no deadline at all, so it is not left to panic.
	let Some(deadline) =
		plan.began.checked_add(plan.lease).filter(|deadline| *deadline > Instant::now())
	else {
		return Outcome::Failed(lease_message(plan));
	};
	// A cancel that has already come is seen before any work starts. Opening the
	// snapshot makes no request to the destination, so it is dropped when cut off.
	let opened = tokio::select! {
		biased;
		() = job.cancel.cancelled() => return Outcome::Cancelled,
		opened = timeout_at(deadline, plan.datastore.transaction(TransactionType::Read)) => opened,
	};
	let tx = match opened {
		Ok(Ok(tx)) => tx,
		Ok(Err(err)) => {
			let detail = plan.secrets.scrub(&err.to_string());
			return Outcome::Failed(format!("the source could not open a snapshot: {detail}"));
		}
		Err(_) => return Outcome::Failed(lease_message(plan)),
	};
	let written = Written::default();
	// Cancelled here alone, once the cause is known, so the work never sees a
	// stop that the outcome does not account for.
	let stop = CancellationToken::new();
	let export = Export {
		id: &job.spec.id,
		chunk_bytes: job.spec.chunk_bytes,
		sink: plan.sink.as_ref(),
		retry: plan.retry,
		max_chunks: MAX_CHUNKS,
		max_manifest_bytes: MAX_MANIFEST_BYTES,
		stop: &stop,
		#[cfg(test)]
		fail_read_after_pieces: None,
	};
	let record = |progress: Progress| job.record(progress);
	let mut work = Box::pin(export.run(&tx, &written, &record));
	let first = tokio::select! {
		biased;
		cancelled = timeout_at(deadline, job.cancel.cancelled()) => Err(match cancelled {
			Ok(()) => Stop::Cancelled,
			Err(_) => Stop::Lease,
		}),
		ran = &mut work => Ok(ran),
	};
	let (ended, wound_down_by) = match first {
		Ok(ran) => {
			let wound_down_by = Instant::now().checked_add(plan.wind_down).unwrap_or(deadline);
			(Ended::Ran(ran), wound_down_by)
		}
		Err(why) => {
			stop.cancel();
			let stopped_at = Instant::now();
			let wound_down_by = stopped_at.checked_add(plan.wind_down).unwrap_or(deadline);
			let given_up_at = stopped_at.checked_add(plan.wind_down / 2).unwrap_or(wound_down_by);
			let ran = match timeout_at(given_up_at, &mut work).await {
				Ok(ran) => Some(ran),
				Err(_) => {
					warn!(
						export_id = job.spec.id,
						"kvexport stopped waiting for its requests to the destination to end: \
						 a request still in flight may complete after the export has ended"
					);
					None
				}
			};
			(Ended::Stopped(why, ran), wound_down_by)
		}
	};
	// The work, and every request it still has in flight, ends here, before the
	// snapshot is closed and before anything is removed.
	drop(work);
	// The close may take at most half of what is left of the window, so a source
	// that stalls closing the snapshot leaves the removal the other half.
	let left = wound_down_by.saturating_duration_since(Instant::now());
	match timeout(left / 2, tx.cancel()).await {
		Ok(Ok(())) => {}
		Ok(Err(err)) => {
			warn!(export_id = job.spec.id, error = %err, "kvexport could not close its transaction");
		}
		Err(_) => {
			warn!(export_id = job.spec.id, "kvexport stopped waiting for its transaction to close");
		}
	}
	// The snapshot is released here, whether or not the source confirmed the
	// close, rather than after the removal.
	drop(tx);
	// A finished export keeps what it wrote. A manifest that already exists
	// belongs to another export: this one wrote nothing, and removes nothing.
	// Every other end, a stopped export whose work went on to finish included,
	// removes what it may have written.
	let keeps = matches!(
		ended,
		Ended::Ran(Ok(_) | Err(Failure::Exists)) | Ended::Stopped(_, Some(Err(Failure::Exists)))
	);
	if !keeps {
		remove_written(job, plan, &written, wound_down_by).await;
	}
	match ended {
		Ended::Ran(Ok(manifest_key)) => Outcome::Finished(manifest_key),
		Ended::Ran(Err(failure)) => Outcome::Failed(failure.scrubbed_message(&plan.secrets)),
		Ended::Stopped(Stop::Cancelled, _) => Outcome::Cancelled,
		Ended::Stopped(Stop::Lease, _) => Outcome::Failed(lease_message(plan)),
	}
}

/// Removes the objects an export may have written, on a best effort and by
/// `wound_down_by`, in the reverse of the order they were written in.
///
/// The manifest comes first, when it was attempted: a manifest write that
/// failed or was cut off may still have stored it, and a manifest must never be
/// left naming chunks that are gone. If it cannot be removed, nothing else is:
/// the export may be whole, and its chunks stay beside it. Otherwise the chunks
/// are removed from the last [`REMOVALS`] at a time.
async fn remove_written(job: &Job, plan: &Plan, written: &Written, wound_down_by: Instant) {
	let removal = async {
		if written.has_manifest() {
			let manifest = manifest_key(&job.spec.id);
			if plan.sink.delete(&manifest).await.is_err() {
				// What the destination said is not logged: it can echo a credential.
				warn!(
					export_id = job.spec.id,
					key = manifest.as_str(),
					"kvexport could not remove a manifest it may have written, so it kept the chunks: the export may be complete"
				);
				return;
			}
		}
		futures::stream::iter((0..written.chunks()).rev())
			.for_each_concurrent(REMOVALS, |index| async move {
				let key = chunk_key(&job.spec.id, index);
				if plan.sink.delete(&key).await.is_err() {
					// What the destination said is not logged: it can echo a credential.
					warn!(
						export_id = job.spec.id,
						key = key.as_str(),
						"kvexport could not remove a chunk it wrote"
					);
				}
			})
			.await;
	};
	if timeout_at(wound_down_by, removal).await.is_err() {
		warn!(export_id = job.spec.id, "kvexport stopped removing the objects it wrote");
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn an_ended_export_is_forgotten_after_its_time() {
		let mut registry = Registry::default();
		let now = Instant::now();
		registry.ended.push_back(("old".to_owned(), now));
		registry.prune(now + RETAIN_FOR - Duration::from_secs(1));
		assert_eq!(registry.ended.len(), 1);
		registry.prune(now + RETAIN_FOR);
		assert!(registry.ended.is_empty());
	}
}
