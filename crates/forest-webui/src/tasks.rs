use super::{ApiError, App, Timed, timed, value};
use axum::{
    Json,
    body::Bytes,
    extract::{Path, Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use forest_protocol::Token;
use forest_runtime::TaskPage;
use serde::Deserialize;

#[derive(Deserialize)]
pub(super) struct ListQuery {
    object: Option<Token>,
    #[serde(default)]
    offset: usize,
}

const PAGE_SIZE: usize = 50;

pub(super) async fn list(
    State(app): State<App>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Timed<TaskPage>>, ApiError> {
    Ok(timed(app.inspector.tasks(
        query.object.as_ref(),
        query.offset,
        PAGE_SIZE,
    )?))
}

pub(super) async fn preview(State(app): State<App>, Path(id): Path<u64>) -> Response {
    let permit = app
        .task_preview
        .acquire_owned()
        .await
        .expect("preview semaphore stays open");
    let payload = match app.inspector.task_payload(id) {
        Ok(payload) => payload,
        Err(error) => return ApiError(error).into_response(),
    };
    let tree = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        payload.decode().map(|input| value::tree(&input))
    });
    match tree.await {
        Ok(Ok(tree)) => Json(tree).into_response(),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Task input could not be decoded",
        )
            .into_response(),
    }
}

pub(super) async fn download(
    State(app): State<App>,
    Path(id): Path<u64>,
) -> Result<Response, ApiError> {
    let input = app.inspector.task_payload(id)?;
    let format = if input.is_invocation() {
        "invocation"
    } else {
        "value"
    };
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"forest-task-{id}.bin\""),
            ),
            (
                header::HeaderName::from_static("x-forest-frame"),
                format.to_owned(),
            ),
        ],
        Bytes::from_owner(input),
    )
        .into_response())
}
