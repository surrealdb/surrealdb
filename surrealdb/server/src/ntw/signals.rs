use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use axum_server::Handle;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::rpc::{self, RpcState};
use crate::telemetry;

/// Start a graceful shutdown:
/// * Signal the Axum Handle when a shutdown signal is received.
/// * End the keyspace exports the routes started, while connections drain.
/// * Stop all WebSocket connections.
/// * Flush all telemetry data.
///
/// A second signal will force an immediate shutdown.
pub fn graceful_shutdown(
	state: Arc<RpcState>,
	canceller: CancellationToken,
	http_handle: Handle<SocketAddr>,
) -> JoinHandle<()> {
	tokio::spawn(stop(state, canceller, http_handle, listen))
}

/// Waits for a first signal from `signals`, then stops the server gracefully:
/// it stops accepting connections, cancels the keyspace exports at once so
/// none starts, and waits both for the connections to drain and for the
/// exports to wind down before it cancels `canceller` and flushes telemetry.
///
/// A second signal, or `canceller` being cancelled by anything else, cuts that
/// wait short: connections are closed and exports are cancelled without
/// waiting for either, so a stalled export cannot hold the process past it. A
/// first signal that cannot be listened for stops the server the same way.
///
/// The graceful wait runs in this task, so it is dropped where it stands when
/// it is cut short, and `canceller` is cancelled only once the wait has ended
/// one way or the other.
pub(crate) async fn stop<S, F>(
	state: Arc<RpcState>,
	canceller: CancellationToken,
	http_handle: Handle<SocketAddr>,
	mut signals: S,
) where
	S: FnMut() -> F,
	F: Future<Output = Result<String>>,
{
	// Listen to the primary OS task signal
	match signals().await {
		Ok(signal) => {
			warn!(target: super::LOG, "{signal} received. Waiting for a graceful shutdown. A second signal will force an immediate shutdown.");
		}
		Err(_) => {
			error!(target: super::LOG, "Failed to listen to shutdown signal. Terminating immediately.");
			force(&state, &http_handle);
			canceller.cancel();
			telemetry::shutdown();
			return;
		}
	}
	let graceful = async {
		// Stop accepting new HTTP connections
		http_handle.graceful_shutdown(None);
		// Wind the exports down while the connections drain. No export starts
		// from here on, and each releases its snapshot before the datastore is
		// closed.
		let connections = async {
			// Wait for all connections to close
			while http_handle.connection_count() > 0 {
				tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
			}
			// Stop accepting new WebSocket connections
			rpc::graceful_shutdown(Arc::clone(&state)).await;
		};
		tokio::join!(connections, state.wind_down_background());
	};
	tokio::select! {
		biased;
		// A normal graceful shutdown
		() = graceful => {}
		// Something else has stopped the server
		() = canceller.cancelled() => force(&state, &http_handle),
		// A secondary signal forces a shutdown
		res = signals() => {
			if let Ok(signal) = res {
				warn!(target: super::LOG, "{signal} received during graceful shutdown. Terminating immediately.");
			} else {
				error!(target: super::LOG, "Failed to listen to shutdown signal. Terminating immediately.");
			}
			force(&state, &http_handle);
		}
	}
	// Cancel the cancellation token
	canceller.cancel();
	// Flush all telemetry data
	telemetry::shutdown();
}

/// Ends the server at once: closes every connection and cancels the exports,
/// waiting for none of them.
fn force(state: &Arc<RpcState>, http_handle: &Handle<SocketAddr>) {
	// Close all HTTP connections immediately
	http_handle.shutdown();
	// Close all WebSocket connections immediately
	rpc::shutdown(state);
	// Cancel the exports, without waiting for them to wind down
	state.kvexports.cancel();
}

#[cfg(unix)]
pub async fn listen() -> Result<String> {
	// Log informational message
	info!(target: super::LOG, "Listening for a system shutdown signal.");
	// Import the OS signals
	use tokio::signal::unix::{SignalKind, signal};
	// Get the operating system signal types
	let mut sighup = signal(SignalKind::hangup())?;
	let mut sigint = signal(SignalKind::interrupt())?;
	let mut sigquit = signal(SignalKind::quit())?;
	let mut sigterm = signal(SignalKind::terminate())?;
	// Listen and wait for the system signals
	tokio::select! {
		// Wait for a SIGHUP signal
		_ = sighup.recv() => {
			Ok(String::from("SIGHUP"))
		}
		// Wait for a SIGINT signal
		_ = sigint.recv() => {
			Ok(String::from("SIGINT"))
		}
		// Wait for a SIGQUIT signal
		_ = sigquit.recv() => {
			Ok(String::from("SIGQUIT"))
		}
		// Wait for a SIGTERM signal
		_ = sigterm.recv() => {
			Ok(String::from("SIGTERM"))
		}
	}
}

#[cfg(windows)]
pub async fn listen() -> Result<String> {
	// Log informational message
	info!(target: super::LOG, "Listening for a system shutdown signal.");
	// Import the OS signals
	use tokio::signal::windows;
	// Get the operating system signal types
	let mut exit = windows::ctrl_c()?;
	let mut leave = windows::ctrl_break()?;
	let mut close = windows::ctrl_close()?;
	let mut shutdown = windows::ctrl_shutdown()?;
	// Listen and wait for the system signals
	tokio::select! {
		// Wait for a CTRL-C signal
		_ = exit.recv() => {
			Ok(String::from("CTRL-C"))
		}
		// Wait for a CTRL-BREAK signal
		_ = leave.recv() => {
			Ok(String::from("CTRL-BREAK"))
		}
		// Wait for a CTRL-CLOSE signal
		_ = close.recv() => {
			Ok(String::from("CTRL-CLOSE"))
		}
		// Wait for a CTRL-SHUTDOWN signal
		_ = shutdown.recv() => {
			Ok(String::from("CTRL-SHUTDOWN"))
		}
	}
}
