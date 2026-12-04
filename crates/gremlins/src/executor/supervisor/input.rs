//! Exact execution input. Streams and one-shot corrections share receipt serving.
use std::{future::Future, sync::Arc, time::Duration};

#[cfg(test)]
#[path = "input_owner_tests.rs"]
mod owner_tests;

use futures::{stream::FuturesUnordered, StreamExt};
use serde_json::Value;
use tokio::io::BufReader;
use tokio::net::unix::OwnedReadHalf;
use tokio::sync::mpsc;

use super::input_rules::{self, bound_error, CommandAction, PendingReceipts};
use super::input_wire::Command;
use super::rpc::ReplyWriter;
use super::run_registry::RunRegistry;
use super::session_task::{bind_global, BoundInput, SessionTaskHandle};
use crate::clients::execution_input::{Delivery, InputControl, InputSender, Receipt};

const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
// Intentional daemon-wide backpressure: bound total retained one-shot work
// across all sessions, even when peers keep executions unsettled.
static CORRECTIONS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(32);

fn command(command: Command<'_>, sender: &InputSender) -> Result<Receipt, String> {
    let (req_id, control) = match command {
        Command::Message { req_id, text } => {
            return sender
                .try_send(req_id.to_owned(), text.to_owned())
                .map_err(|e| e.to_string());
        }
        Command::Pause { req_id } => (req_id, InputControl::Pause),
        Command::Step { req_id } => (req_id, InputControl::Step),
        Command::Resume { req_id } => (req_id, InputControl::Resume),
        Command::Bail { req_id, reason } => (req_id, InputControl::Bail(reason.map(str::to_owned))),
    };
    sender
        .try_control(req_id.to_owned(), control)
        .map_err(|e| e.to_string())
}

struct WriterTask(tokio::task::JoinHandle<()>);
impl Drop for WriterTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) async fn handle_input(
    request: &Value,
    registry: &Arc<RunRegistry>,
    owner: Option<&SessionTaskHandle>,
    reader: BufReader<OwnedReadHalf>,
    writer: &ReplyWriter,
) {
    let bound = match async {
        input_rules::validate_wire(request)?;
        match owner {
            Some(owner) => owner.bind_input(request).await,
            None => bind_global(request, registry).await,
        }
    }
    .await
    {
        Ok(bound) => bound,
        Err(error) => {
            let _ = writer.write_json_line(&error).await;
            return;
        }
    };
    let output = writer.clone();
    tokio::select! {
        _ = writer.closed() => { bound.release_claim(); }
        _ = serve_bound_io(request, &bound, reader, move |frame| {
            let output = output.clone();
            async move { output.write_json_line(&frame).await }
        }) => {}
    }
}

/// Enqueue exactly once while holding ownership, then release even on rejection.
fn correction(request: &Value, bound: &BoundInput) -> Result<Receipt, Value> {
    let result = bound.enqueue(|sender| {
        sender
            .try_send(
                request
                    .get("req_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                request
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
            )
            .map_err(|error| error.to_string())
    });
    bound.release_claim();
    result.map_err(|error| bound_error(request, &error))
}

pub(super) async fn handle_correction(
    request: &Value,
    owner: &SessionTaskHandle,
    writer: &ReplyWriter,
) {
    if let Err(frame) = input_rules::validate_wire(request) {
        tokio::select! {
            _ = writer.closed() => {},
            _ = tokio::time::timeout(WRITE_TIMEOUT, writer.write_json_line(&frame)) => {},
        }
        return;
    }
    let permit = match CORRECTIONS.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            let frame = bound_error(request, "too many pending input receipts");
            tokio::select! {
                _ = writer.closed() => {},
                _ = tokio::time::timeout(WRITE_TIMEOUT, writer.write_json_line(&frame)) => {},
            }
            return;
        }
    };
    let result = async {
        let bound = owner.bind_input(request).await?;
        correction(request, &bound)
    }
    .await;
    let receipt_request = serde_json::json!({"req_id": request.get("req_id")});
    let writer = writer.clone();
    // Teardown may race registration after enqueue and abort receipt publication.
    // This intentionally has the same loss semantics as disconnect: the closing
    // session socket tells the caller its outstanding receipts are no longer available.
    // The permit bounds retained receipts.
    let task = tokio::spawn(async move {
        let _permit = permit;
        let output = writer.clone();
        let write = move |frame| {
            let output = output.clone();
            async move { output.write_json_line(&frame).await }
        };
        tokio::select! {
            _ = writer.closed() => {}
            _ = serve_pending_io::<BufReader<tokio::io::Empty>, _, _>(
                None, None, Some((receipt_request, result)), std::future::pending(), write,
            ) => {}
        }
    });
    owner.push_aux_socket(task).await;
}

async fn serve_bound_io<R, W, F>(request: &Value, bound: &BoundInput, reader: R, write: W)
where
    R: tokio::io::AsyncBufRead + Unpin,
    W: Fn(Value) -> F + Clone + Send + 'static,
    F: Future<Output = Result<(), String>> + Send,
{
    // No pipelined command may dispatch before a successful ACK.
    let acknowledged = tokio::select! {
        biased;
        _ = bound.closed() => false,
        _ = bound.sender.closed() => false,
        result = tokio::time::timeout(WRITE_TIMEOUT, write(input_rules::input_bound(&bound.identity, request))) => matches!(result, Ok(Ok(()))),
    };
    if acknowledged {
        serve_pending_io(
            Some(bound),
            Some(reader),
            None,
            bound.sender.closed(),
            write,
        )
        .await;
    }
    bound.release_claim();
}

/// The sole receipt settlement loop, used by both stream and one-shot input.
async fn serve_pending_io<R, W, F>(
    bound: Option<&BoundInput>,
    mut reader: Option<R>,
    initial: Option<(Value, Result<Receipt, Value>)>,
    revoked: impl Future<Output = ()>,
    write: W,
) where
    R: tokio::io::AsyncBufRead + Unpin,
    W: Fn(Value) -> F + Clone + Send + 'static,
    F: Future<Output = Result<(), String>> + Send,
{
    debug_assert_eq!(bound.is_some(), reader.is_some());
    tokio::pin!(revoked);
    // Rejections have no receipt work. Write them directly under the same deadline
    // rather than spawning a writer solely to drain a single error.
    let initial = match initial {
        Some((_, Err(frame))) => {
            let _ = tokio::time::timeout(WRITE_TIMEOUT, write(frame)).await;
            return;
        }
        initial => initial,
    };
    let (output, mut frames) = mpsc::channel::<Value>(64);
    let mut writer_task = WriterTask(tokio::spawn(async move {
        while let Some(frame) = frames.recv().await {
            if !matches!(
                tokio::time::timeout(WRITE_TIMEOUT, write(frame)).await,
                Ok(Ok(()))
            ) {
                break;
            }
        }
    }));
    let mut pending = FuturesUnordered::new();
    let mut receipts = PendingReceipts::new();
    let mut drain_output = initial.is_some();
    if let Some((request, result)) = initial {
        match result {
            Ok(receipt) => {
                let (token, frame) =
                    receipts.queued(request.get("req_id").cloned().unwrap_or(Value::Null));
                if output.try_send(frame).is_err() {
                    return;
                }
                pending.push(settlement(token, receipt));
            }
            Err(_) => unreachable!("enqueue errors are written before spawning the writer"),
        }
    }
    loop {
        if drain_output && receipts.is_empty() {
            break;
        }
        tokio::select! {
            biased;
            result = pending.next(), if !receipts.is_empty() => {
                if let Some((token, delivery)) = result {
                    if let Some(frame) = receipts.settled(token, delivery) {
                        if output.try_send(frame).is_err() { break; }
                    }
                }
            }
            _ = async { bound.unwrap().closed().await }, if !drain_output && bound.is_some() => break,
            _ = &mut revoked, if !drain_output && bound.is_some() => {
                // Preserve original incorporation results, including races with revocation.
                drain_output = true;
                bound.unwrap().release_claim();
                while let Some((token, delivery)) = pending.next().await {
                    if let Some(frame) = receipts.settled(token, delivery) {
                        if output.try_send(frame).is_err() { break; }
                    }
                }
                for frame in receipts.revoke() {
                    if output.try_send(frame).is_err() { break; }
                }
                break;
            }
            _ = output.closed() => break,
            result = async { crate::executor::socket::read_json_line(reader.as_mut().unwrap()).await }, if reader.is_some() => {
                let request = match result { Ok(Some(request)) if !drain_output => request, _ => break };
                let decoded = match input_rules::command_action(&request, &receipts, output.capacity()) {
                    CommandAction::Detach => {
                        bound.unwrap().release_claim();
                        if output.try_send(serde_json::json!({"type":"detached"})).is_err() { break; }
                        drain_output = true;
                        continue;
                    }
                    CommandAction::Close => break,
                    CommandAction::Enqueue(command) => command,
                    CommandAction::Reject(frame) => {
                        if output.try_send(frame).is_err() { break; }
                        continue;
                    }
                };
                match bound.unwrap().enqueue(|sender| command(decoded, sender)) {
                    Ok(receipt) => {
                        let (token, frame) = receipts.queued(request.get("req_id").cloned().unwrap_or(Value::Null));
                        if output.try_send(frame).is_err() { break; }
                        pending.push(settlement(token, receipt));
                    }
                    Err(message) => {
                        if output.try_send(bound_error(&request, &message)).is_err() { break; }
                    }
                }
            }
        }
    }
    if let Some(bound) = bound {
        bound.release_claim();
    }
    drop(output);
    // Disconnect stops publication; a connected, detached peer still gets final receipts.
    if drain_output {
        // Each write already has a deadline; a shorter overall drain could lose
        // a final receipt to a connected but backpressured peer.
        let _ = (&mut writer_task.0).await;
    }
}

async fn settlement(token: u64, receipt: Receipt) -> (u64, Delivery) {
    (token, receipt.await.unwrap_or(Delivery::NotDelivered))
}
