//! REST API for submitting tickets, reading queue status, and answering questions.
//! It only reads and writes the shared queue. The daemon runs the jobs.

use pipeline_core::{
    queue::{revision_limit, AnswerError, FeedbackError, Queue, RequeueError, State as JobState, SubmitError},
    validate::{validate_base, validate_repository},
};
use anyhow::{ensure, Context, Result};
use axum::{
    body::to_bytes,
    extract::{Path, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::json;
use std::{env, net::SocketAddr, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, signal, sync::Semaphore, time::timeout};

struct Server {
    queue: Queue,
    authorization: HeaderValue,
    targets: Vec<Target>,
    submissions: Arc<Semaphore>,
}

struct Target {
    repository: String,
    base: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Submission {
    publish: Option<bool>,
    repository: String,
    base: String,
    ticket: String,
    #[serde(default = "default_source")]
    source: String,
    #[serde(default, deserialize_with = "pipeline_core::config::optional_object")]
    config: Option<pipeline_core::config::Config>,
}

fn default_source() -> String {
    pipeline_core::source::DEFAULT_SOURCE.into()
}

fn response(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

impl Server {
    fn configure() -> Result<Self> {
        let token = env::var("PIPELINE_API_TOKEN").context("Set PIPELINE_API_TOKEN")?;
        ensure!(
            (32..=256).contains(&token.len())
                && token.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
            "PIPELINE_API_TOKEN must be 32–256 characters using letters, numbers, hyphens, underscores, or dots"
        );
        let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))?;
        authorization.set_sensitive(true);
        let targets = env::var("PIPELINE_API_TARGETS")
            .context("Set PIPELINE_API_TARGETS to comma-separated OWNER/REPO@BASE entries")?
            .split(',')
            .map(|entry| {
                let (repository, base) = entry.trim().split_once('@')
                    .context("Expected OWNER/REPO@BASE in PIPELINE_API_TARGETS")?;
                validate_repository(repository)?;
                validate_base(base)?;
                Ok(Target { repository: repository.into(), base: base.into() })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            queue: Queue::from_env()?,
            authorization,
            targets,
            submissions: Arc::new(Semaphore::new(16)),
        })
    }
}

fn is_authorized(server: &Server, headers: &HeaderMap) -> bool {
    headers.get(header::AUTHORIZATION).is_some_and(|provided| {
        bool::from(provided.as_bytes().ct_eq(server.authorization.as_bytes()))
    })
}

fn is_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedbackSubmission {
    feedback: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AnswerSubmission {
    decision_id: Option<u64>,
    answer: String,
}

async fn cancel_job(
    State(server): State<Arc<Server>>,
    Path(id): Path<u64>,
    headers: HeaderMap,
) -> Response {
    if !is_authorized(&server, &headers) {
        return unauthorized();
    }
    match tokio::task::spawn_blocking(move || server.queue.cancel(id)).await {
        Ok(Ok(())) => Json(json!({"id":id,"cancel_requested":true})).into_response(),
        Ok(Err(_)) => response(StatusCode::CONFLICT, "Unable to request cancellation"),
        Err(_) => response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Cancellation task failed",
        ),
    }
}

async fn requeue_job(State(server): State<Arc<Server>>, Path(id): Path<u64>, headers: HeaderMap) -> Response {
    if !is_authorized(&server, &headers) {
        return unauthorized();
    }
    match tokio::task::spawn_blocking(move || server.queue.requeue(id)).await {
        Ok(Ok(())) => Json(json!({ "id": id, "state": "queued" })).into_response(),
        Ok(Err(error)) => match error.downcast_ref::<RequeueError>() {
            Some(RequeueError::NotFound) => response(StatusCode::NOT_FOUND, "No job has that ID"),
            Some(RequeueError::NotBlocked) => response(StatusCode::CONFLICT, "Only a blocked job can be requeued"),
            None => {
                eprintln!("Requeue failed: {error:?}");
                response(StatusCode::INTERNAL_SERVER_ERROR, "Could not requeue the job")
            }
        },
        Err(error) => {
            eprintln!("Requeue task failed: {error:?}");
            response(StatusCode::INTERNAL_SERVER_ERROR, "Could not requeue the job")
        }
    }
}

async fn job_decisions(State(server): State<Arc<Server>>, Path(id): Path<u64>, headers: HeaderMap) -> Response {
    if !is_authorized(&server, &headers) {
        return unauthorized();
    }
    match tokio::task::spawn_blocking(move || server.queue.jobs(Some(id))).await {
        Ok(Ok(mut jobs)) => match jobs.pop() {
            Some(job) => ([("cache-control", "no-store")], Json(job.decisions)).into_response(),
            None => response(StatusCode::NOT_FOUND, "No job has that ID"),
        },
        _ => response(StatusCode::INTERNAL_SERVER_ERROR, "Could not read decision history"),
    }
}

async fn job_feedback(State(server): State<Arc<Server>>, Path(id): Path<u64>, headers: HeaderMap) -> Response {
    if !is_authorized(&server, &headers) {
        return unauthorized();
    }
    match tokio::task::spawn_blocking(move || server.queue.feedback_status(id)).await {
        Ok(Ok(Some((pending, handled)))) => Json(json!({ "pending": pending, "handled": handled })).into_response(),
        Ok(Ok(None)) => response(StatusCode::NOT_FOUND, "No job has that ID"),
        other => {
            eprintln!("Feedback status failed: {other:?}");
            response(StatusCode::INTERNAL_SERVER_ERROR, "Could not read the feedback")
        }
    }
}

#[derive(Deserialize)]
struct EventCursor {
    after: Option<u64>,
    limit: Option<usize>,
}

/// Events after a cursor. The response's `next` is the cursor for the following page.
async fn list_events(
    State(server): State<Arc<Server>>,
    Query(cursor): Query<EventCursor>,
    headers: HeaderMap,
) -> Response {
    if !is_authorized(&server, &headers) {
        return unauthorized();
    }
    let after = cursor.after.unwrap_or(0);
    let limit = cursor.limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return response(StatusCode::BAD_REQUEST, "limit must be 1–500");
    }
    match tokio::task::spawn_blocking(move || server.queue.events_after(after, limit)).await {
        Ok(Ok(events)) => {
            let next = events.last().map_or(after, |event| event.id);
            Json(json!({ "events": events, "next": next })).into_response()
        }
        other => {
            eprintln!("Event feed failed: {other:?}");
            response(StatusCode::INTERNAL_SERVER_ERROR, "Could not read events")
        }
    }
}

async fn feedback_job(
    State(server): State<Arc<Server>>,
    Path(id): Path<u64>,
    request: Request,
) -> Response {
    if !is_authorized(&server, request.headers()) {
        return unauthorized();
    }
    if !is_json(request.headers()) {
        return response(StatusCode::UNSUPPORTED_MEDIA_TYPE, "Expected application/json");
    }
    let Ok(permit) = server.submissions.clone().try_acquire_owned() else {
        return response(StatusCode::SERVICE_UNAVAILABLE, "Submission service is busy");
    };
    let body = match timeout(Duration::from_secs(5), to_bytes(request.into_body(), 16 * 1024)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return response(StatusCode::BAD_REQUEST, "Request body is unreadable or exceeds 16 KiB"),
        Err(_) => return response(StatusCode::REQUEST_TIMEOUT, "Request body timed out"),
    };
    let Ok(submission) = serde_json::from_slice::<FeedbackSubmission>(&body) else {
        return response(StatusCode::BAD_REQUEST, "Expected a feedback string");
    };
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        server.queue.submit_feedback(id, &submission.feedback, revision_limit()?)
    })
    .await
    {
        Ok(Ok(revision)) => Json(json!({ "id": id, "accepted": true, "revision_job": revision })).into_response(),
        Ok(Err(error)) => match error.downcast_ref::<FeedbackError>() {
            Some(FeedbackError::NotFound) => response(StatusCode::NOT_FOUND, "No job has that ID"),
            Some(FeedbackError::NotAwaitingReview) => {
                response(StatusCode::CONFLICT, "Feedback is accepted while a pull request is open")
            }
            Some(FeedbackError::Invalid(message)) => response(StatusCode::BAD_REQUEST, message),
            None => {
                eprintln!("Feedback failed: {error:?}");
                response(StatusCode::INTERNAL_SERVER_ERROR, "Could not save the feedback")
            }
        },
        Err(error) => {
            eprintln!("Feedback task failed: {error:?}");
            response(StatusCode::INTERNAL_SERVER_ERROR, "Could not save the feedback")
        }
    }
}

async fn answer_job(
    State(server): State<Arc<Server>>,
    Path(id): Path<u64>,
    request: Request,
) -> Response {
    if !is_authorized(&server, request.headers()) {
        return unauthorized();
    }
    if !is_json(request.headers()) {
        return response(StatusCode::UNSUPPORTED_MEDIA_TYPE, "Expected application/json");
    }
    let Ok(permit) = server.submissions.clone().try_acquire_owned() else {
        return response(StatusCode::SERVICE_UNAVAILABLE, "Submission service is busy");
    };
    // The answer may be 8 KiB of text plus JSON escaping, so allow a larger body than submissions.
    let body = match timeout(Duration::from_secs(5), to_bytes(request.into_body(), 16 * 1024)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return response(StatusCode::BAD_REQUEST, "Request body is unreadable or exceeds 16 KiB"),
        Err(_) => return response(StatusCode::REQUEST_TIMEOUT, "Request body timed out"),
    };
    let Ok(submission) = serde_json::from_slice::<AnswerSubmission>(&body) else {
        return response(StatusCode::BAD_REQUEST, "Expected an answer string");
    };
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        server.queue.answer_decision(id, submission.decision_id, &submission.answer)
    })
    .await
    {
        Ok(Ok(())) => Json(json!({ "id": id, "state": "queued" })).into_response(),
        Ok(Err(error)) => match error.downcast_ref::<AnswerError>() {
            Some(AnswerError::NotFound) => response(StatusCode::NOT_FOUND, "No job has that ID"),
            Some(AnswerError::Stale) => response(StatusCode::CONFLICT, "Outstanding question changed"),
            Some(AnswerError::NotAwaiting) => {
                response(StatusCode::CONFLICT, "Only a job awaiting input can be answered")
            }
            Some(AnswerError::Invalid(message)) => response(StatusCode::BAD_REQUEST, message),
            None => {
                eprintln!("Answer failed: {error:?}");
                response(StatusCode::INTERNAL_SERVER_ERROR, "Could not save the answer")
            }
        },
        other => {
            eprintln!("Answer failed: {other:?}");
            response(StatusCode::INTERNAL_SERVER_ERROR, "Could not save the answer")
        }
    }
}

fn unauthorized() -> Response {
    let mut reply = response(StatusCode::UNAUTHORIZED, "A valid bearer token is required");
    reply.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    reply
}

#[derive(Deserialize)]
struct JobFilter {
    state: Option<String>,
}

async fn list_jobs(
    State(server): State<Arc<Server>>,
    Query(filter): Query<JobFilter>,
    headers: HeaderMap,
) -> Response {
    if !is_authorized(&server, &headers) {
        return unauthorized();
    }
    let state = match filter.state.as_deref().map(parse_state).transpose() {
        Ok(state) => state,
        Err(()) => return response(StatusCode::BAD_REQUEST, "Unknown job state"),
    };
    match tokio::task::spawn_blocking(move || server.queue.list_statuses(state)).await {
        Ok(Ok(jobs)) => Json(json!({ "jobs": jobs })).into_response(),
        other => {
            eprintln!("Queue status failed: {other:?}");
            response(StatusCode::INTERNAL_SERVER_ERROR, "Could not read the queue")
        }
    }
}

/// Parses a job state name as it appears in JSON, such as `awaiting_input`.
fn parse_state(name: &str) -> std::result::Result<JobState, ()> {
    serde_json::from_value(serde_json::Value::String(name.to_owned())).map_err(|_| ())
}

async fn show_job(State(server): State<Arc<Server>>, Path(id): Path<u64>, headers: HeaderMap) -> Response {
    if !is_authorized(&server, &headers) {
        return unauthorized();
    }
    match tokio::task::spawn_blocking(move || server.queue.statuses(Some(id))).await {
        Ok(Ok(jobs)) => match jobs.into_iter().next() {
            Some(job) => Json(json!(job)).into_response(),
            None => response(StatusCode::NOT_FOUND, "No job has that ID"),
        },
        other => {
            eprintln!("Queue status failed: {other:?}");
            response(StatusCode::INTERNAL_SERVER_ERROR, "Could not read the queue")
        }
    }
}

async fn submit(State(server): State<Arc<Server>>, request: Request) -> Response {
    if !is_authorized(&server, request.headers()) {
        return unauthorized();
    }
    let is_json = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !is_json {
        return response(StatusCode::UNSUPPORTED_MEDIA_TYPE, "Expected application/json");
    }

    let Ok(permit) = server.submissions.clone().try_acquire_owned() else {
        return response(StatusCode::SERVICE_UNAVAILABLE, "Submission service is busy");
    };
    let body = match timeout(Duration::from_secs(5), to_bytes(request.into_body(), 4096)).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return response(StatusCode::BAD_REQUEST, "Request body is unreadable or exceeds 4 KiB"),
        Err(_) => return response(StatusCode::REQUEST_TIMEOUT, "Request body timed out"),
    };
    let Ok(job) = serde_json::from_slice::<Submission>(&body) else {
        return response(StatusCode::BAD_REQUEST, "Expected repository, base, ticket and optional source and worker config");
    };
    let Some(target) = server.targets.iter().find(|target| {
        target.repository.eq_ignore_ascii_case(&job.repository) && target.base == job.base
    }) else {
        return response(StatusCode::FORBIDDEN, "Repository and base are outside the allowed targets");
    };

    let repository = target.repository.clone();
    let base = target.base.clone();
    let source = job.source.clone();
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        server.queue.submit_request(&repository, &base, &source, &job.ticket, job.config, job.publish)
    }).await {
        Ok(Ok(id)) => (StatusCode::ACCEPTED, Json(json!({ "id": id, "state": "queued" }))).into_response(),
        Ok(Err(error)) if matches!(error.downcast_ref(), Some(SubmitError::Invalid(_))) => {
            response(StatusCode::BAD_REQUEST, "Invalid ticket or target")
        }
        Ok(Err(error)) if matches!(error.downcast_ref(), Some(SubmitError::Duplicate)) => {
            response(StatusCode::CONFLICT, "An unfinished job already exists for this repository and ticket")
        }
        other => {
            eprintln!("Queue submission failed: {other:?}");
            response(StatusCode::INTERNAL_SERVER_ERROR, "Could not save the job")
        }
    }
}

fn main() -> Result<()> {
    serve()
}

fn bind_address(value: &str, private_network: bool) -> Result<SocketAddr> {
    let address: SocketAddr = value.parse().context("PIPELINE_API_BIND must be a socket address")?;
    ensure!(address.ip().is_loopback() || private_network,
        "Non-loopback API binding requires PIPELINE_API_PRIVATE_NETWORK=1 and a private network behind HTTPS");
    Ok(address)
}

// Only expose readiness, never queue contents or error messages.
async fn health(State(server): State<Arc<Server>>) -> StatusCode {
    match tokio::task::spawn_blocking(move || server.queue.check_readable()).await {
        Ok(Ok(_)) => StatusCode::NO_CONTENT,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}

fn serve() -> Result<()> {
    let address = bind_address(
        &env::var("PIPELINE_API_BIND").unwrap_or_else(|_| "127.0.0.1:8787".into()),
        env::var("PIPELINE_API_PRIVATE_NETWORK").as_deref() == Ok("1"),
    )?;
    let server = Arc::new(Server::configure()?);

    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(async {
        let listener = TcpListener::bind(address).await.context("Binding submission API")?;
        let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
        let routes = Router::new()
            .route("/healthz", get(health))
            .route("/v1/jobs", get(list_jobs).post(submit))
            .route("/v1/jobs/{id}", get(show_job))
            .route("/v1/jobs/{id}/decisions", get(job_decisions))
            .route("/v1/jobs/{id}/answer", post(answer_job))
            .route("/v1/jobs/{id}/feedback", get(job_feedback).post(feedback_job))
            .route("/v1/jobs/{id}/cancel", post(cancel_job))
            .route("/v1/jobs/{id}/requeue", post(requeue_job))
            .route("/v1/events", get(list_events))
            .with_state(server);
        eprintln!("Ticket submission API listening on {}", listener.local_addr()?);
        axum::serve(listener, routes)
            .with_graceful_shutdown(async move {
                tokio::select! {
                    _ = terminate.recv() => {}
                    _ = signal::ctrl_c() => {}
                }
            })
            .await
            .context("Serving ticket submissions")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submission_accepts_references_but_cannot_override_host_capture() {
        let mut body = json!({"repository":"owner/repo","base":"main","ticket":"fixture","source":"text"});
        assert!(serde_json::from_value::<Submission>(body.clone()).is_ok());
        for field in ["requirements", "source_path", "source_url", "credentials"] {
            body[field] = json!("override");
            assert!(serde_json::from_value::<Submission>(body.clone()).is_err());
            body.as_object_mut().unwrap().remove(field);
        }
    }

    #[test]
    fn submission_accepts_a_config_object_and_never_a_server_path() {
        let mut body = json!({"repository":"owner/repo","base":"main","ticket":"SA-733"});
        assert!(serde_json::from_value::<Submission>(body.clone()).unwrap().config.is_none());
        body["config"] = json!({"version":1,"tools":{"rust":{"components":["rustfmt"]}}});
        let job = serde_json::from_value::<Submission>(body.clone()).unwrap();
        assert_eq!(serde_json::to_value(job.config).unwrap(), body["config"]);
        for invalid in [
            json!("/tmp/services.yml"), json!(null), json!([1,null,{"node":{"version":"22"}}]),
            json!({"version":1,"tools":{"node":["22","npm-ci"]}}),
            json!({"version":1,"tools":{"rust":{"components":["unknown"]}}}),
            json!({"version":1,"services":{"postgres":{"type":"postgres","version":16,"database":"postgres"}}}),
            json!({"version":1,"tools":{"bazel":{"version":"latest"}}}),
        ] {
            body["config"] = invalid;
            assert!(serde_json::from_value::<Submission>(body.clone()).is_err());
        }
    }
}

#[test]
fn non_loopback_requires_explicit_private_network() {
    assert!(bind_address("127.0.0.1:8787", false).is_ok());
    assert!(bind_address("[::1]:8787", false).is_ok());
    assert!(bind_address("0.0.0.0:8787", false).is_err());
    assert!(bind_address("[::]:8787", false).is_err());
    assert!(bind_address("0.0.0.0:8787", true).is_ok());
}
