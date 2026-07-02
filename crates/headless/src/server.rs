use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tower_http::{
    cors::{Any, CorsLayer},
    services::ServeDir,
};
use vrcx_0_application::{format_runtime_output_event, RuntimeEventSink, RuntimeOutputMode};
use vrcx_0_runtime_host::RuntimeHostState;

#[derive(Clone)]
pub struct ServerState {
    pub runtime_state: Arc<RuntimeHostState>,
    pub event_sender: broadcast::Sender<(String, Value)>,
}

#[derive(Deserialize)]
pub struct InvokeRequest {
    pub command: String,
    pub args: Option<Value>,
}

#[derive(Serialize)]
pub struct InvokeResponse {
    pub success: bool,
    pub data: Option<Value>,
    pub error: Option<String>,
}

pub async fn start_server(
    state: Arc<RuntimeHostState>,
    host: &str,
    port: u16,
    web_dir: PathBuf,
    event_sender: broadcast::Sender<(String, Value)>,
) -> Result<(), Box<dyn std::error::Error>> {
    let server_state = ServerState {
        runtime_state: state,
        event_sender,
    };

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let serve_dir = ServeDir::new(web_dir).append_index_html_on_directories(true);

    let app = Router::new()
        .nest_service("/", serve_dir)
        .route("/api/invoke", post(handle_invoke))
        .route("/api/events", get(ws_handler))
        .layer(cors)
        .with_state(server_state);

    let addr: SocketAddr = format!("{}:{}", host, port).parse()?;
    println!("Web server listening on http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

async fn handle_invoke(
    State(state): State<ServerState>,
    Json(payload): Json<InvokeRequest>,
) -> axum::response::Response {
    // Basic dispatcher. For now, we return a generic error if the command isn't mapped.
    // In a full implementation, we map the Tauri command strings to the underlying Rust functions.
    println!("Received invoke request for command: {}", payload.command);

    let result = match payload.command.as_str() {
        "app__check_game_running" => Err("Not fully mapped in headless API yet".to_string()),
        _ => Err(format!("Command '{}' not found", payload.command)),
    };

    match result {
        Ok(data) => (
            StatusCode::OK,
            Json(InvokeResponse {
                success: true,
                data: Some(data),
                error: None,
            }),
        )
            .into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(InvokeResponse {
                success: false,
                data: None,
                error: Some(err),
            }),
        )
            .into_response(),
    }
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<ServerState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state.event_sender.subscribe()))
}

async fn handle_socket(mut socket: WebSocket, mut receiver: broadcast::Receiver<(String, Value)>) {
    while let Ok((event, payload)) = receiver.recv().await {
        let msg = json!({
            "event": event,
            "payload": payload
        });

        if socket
            .send(Message::Text(msg.to_string().into()))
            .await
            .is_err()
        {
            break;
        }
    }
}

#[derive(Clone)]
pub struct BroadcastEventSink {
    pub inner: Arc<dyn RuntimeEventSink>,
    pub sender: broadcast::Sender<(String, Value)>,
}

impl RuntimeEventSink for BroadcastEventSink {
    fn emit(&self, event: &str, payload: Value) {
        self.inner.emit(event, payload.clone());
        let _ = self.sender.send((event.to_string(), payload));
    }
}
