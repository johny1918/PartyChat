use axum::{extract::{ws::{Message, WebSocket, WebSocketUpgrade}, State}, response::IntoResponse, routing::get, Router, };
use futures_util::{SinkExt, StreamExt};
use std::{collections::HashMap, fs::{self, OpenOptions}, io::{BufRead, BufReader, Write}, net::SocketAddr, path::Path, sync::Arc, };
use axum::response::Html;
use tokio::sync::{mpsc::UnboundedSender, RwLock};
use tracing::{error, info};
use anyhow::Result;
use axum::extract::ConnectInfo;
use serde::{Deserialize, Serialize};
use axum::extract::ws::Utf8Bytes;

// Shared state type
type Clients = Arc<RwLock<HashMap<SocketAddr, UnboundedSender<Message>>>>;
const CHAT_FILE: &str = "data/chat.log";
const MAX_FILE_SIZE: u64 = 5 * 1024 * 1024; // 5 MB

#[derive(Clone)]
struct AppState {
    clients: Clients,
    storage: Arc<RwLock<ChatStorage>>,
}

struct ChatStorage {
    path: String,
}

impl ChatStorage {
    fn new(path: &str) -> Result<Self> {
        // Ensure directory exists
        let parent = Path::new(path).parent().unwrap();
        if !parent.exists() {
            fs::create_dir_all(parent)?;
        }

        // Create file if not exists
        if !Path::new(path).exists() {
            fs::File::create(path)?;
        }

        Ok(Self {
            path: path.to_string(),
        })
    }

    // Append a message (JSON line) to the file
    fn append(&self, msg: &ChatMessage) -> Result<()> {
        let mut file = OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)?;

        let line = serde_json::to_string(msg)?;
        writeln!(file, "{}", line)?;

        self.check_rotate()?;
        Ok(())
    }

    // Load all messages
    fn load_all(&self) -> Result<Vec<ChatMessage>> {
        let file = OpenOptions::new().read(true).open(&self.path)?;
        let reader = BufReader::new(file);

        let mut messages = Vec::new();
        for line in reader.lines() {
            if let Ok(l) = line {
                if let Ok(msg) = serde_json::from_str::<ChatMessage>(&l) {
                    messages.push(msg);
                }
            }
        }
        Ok(messages)
    }

    // Rotate file if larger than MAX_FILE_SIZE
    fn check_rotate(&self) -> Result<()> {
        let metadata = fs::metadata(&self.path)?;
        if metadata.len() <= MAX_FILE_SIZE {
            return Ok(());
        }

        // Simple FIFO rotation: keep last 1000 lines
        let messages = self.load_all()?;
        let keep = messages.into_iter().rev().take(1000).collect::<Vec<_>>();
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&self.path)?;

        for msg in keep.into_iter().rev() {
            let line = serde_json::to_string(&msg)?;
            writeln!(file, "{}", line)?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChatMessage {
    name: String,
    text: String,
    timestamp: String, // ISO8601 format (e.g. 2025-10-18T11:50:00Z)
}


#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let storage = Arc::new(RwLock::new(ChatStorage::new(CHAT_FILE)?));
    let clients: Clients = Arc::new(RwLock::new(HashMap::new()));

    let app_state = AppState { clients, storage };

    let app = Router::new()
        .route("/", get(index_handler))
        .route("/ws", get(ws_handler))
        .with_state(app_state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    info!("Server running on http://127.0.0.1:8080");

    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}
async fn index_handler() -> impl IntoResponse {
    Html(include_str!("../static/index.html"))
}
// Called when client connects to /ws
async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> impl IntoResponse {

    ws.on_upgrade(move |socket| handle_socket(socket, addr, state))
}

// Handles one client's lifetime
async fn handle_socket(mut socket: WebSocket, addr: SocketAddr, state: AppState) {
    info!("Client connected: {}", addr);

    // 1. Load chat history and send to client
    {
        let storage = state.storage.read().await;
        if let Ok(history) = storage.load_all() {
            for msg in history {
                let json = serde_json::to_string(&msg).unwrap();
                if socket.send(Message::Text(Utf8Bytes::from(json))).await.is_err() {
                    break;
                }
            }
        }
    }

    // 2. Prepare outgoing messages channel
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    state.clients.write().await.insert(addr, tx);

    // 3. Split socket for sending/receiving
    let (mut sender, mut receiver) = socket.split();

    // Task to send messages to client
    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if sender.send(msg).await.is_err() {
                break;
            }
        }
    });

    // 4. Receive messages from this client
    while let Some(Ok(msg)) = receiver.next().await {
        match msg {
            Message::Text(text) => {
                match serde_json::from_str::<ChatMessage>(&text) {
                    Ok(mut chat_msg) => {
                        use chrono::Utc;

                        // Add timestamp
                        chat_msg.timestamp = Utc::now().to_rfc3339();

                        info!("{} says: {}", chat_msg.name, chat_msg.text);

                        // Save to file
                        let storage = state.storage.clone();
                        let chat_clone = chat_msg.clone();
                        tokio::spawn(async move {
                            let _ = storage.write().await.append(&chat_clone);
                        });

                        // Broadcast to all clients
                        let json = serde_json::to_string(&chat_msg).unwrap();
                        broadcast_message(&state.clients, Message::Text(Utf8Bytes::from(json))).await;
                    }
                    Err(e) => error!("Invalid message from {}: {}", addr, e),
                }
            }
            Message::Close(_) => {
                info!("Client {} disconnected", addr);
                break;
            }
            _ => {}
        }
    }

    // Clean up
    send_task.abort();
    state.clients.write().await.remove(&addr);
    info!("Client {} removed", addr);
}

// Broadcast to all connected clients except sender
async fn broadcast_message(clients: &Clients, msg: Message) {
    let clients = clients.read().await;
    for (_, tx) in clients.iter() {
        let _ = tx.send(msg.clone());
    }
}
