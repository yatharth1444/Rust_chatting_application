use warp::Filter;
use std::sync::{Arc, Mutex};
use futures_util::{SinkExt, StreamExt};
use warp::ws::{Message, WebSocket};
use tokio::sync::mpsc;
use uuid::Uuid;

type Clients = Arc<Mutex<std::collections::HashMap<Uuid, mpsc::UnboundedSender<Result<Message, warp::Error>>>>>;

#[tokio::main]
async fn main() {
    // Shared state for connected clients
    let clients: Clients = Arc::new(Mutex::new(std::collections::HashMap::new()));

    // WebSocket route
    let clients_filter = warp::any().map(move || clients.clone());

    let ws_route = warp::path("ws")
        .and(warp::ws())
        .and(clients_filter)
        .map(|ws: warp::ws::Ws, clients| {
            ws.on_upgrade(move |socket| handle_connection(socket, clients))
        });

    // Serve the routes
    let routes = ws_route.with(warp::cors().allow_any_origin());

    println!("Server started at ws://127.0.0.1:3030/ws");
    warp::serve(routes).run(([127, 0, 0, 1], 3030)).await;
}

// Handle each websocket connection
async fn handle_connection(ws: WebSocket, clients: Clients) {
    let (mut sender, mut receiver) = ws.split();

    // Channel to send messages to this client
    let (tx, mut rx) = mpsc::unbounded_channel();

    let client_id = Uuid::new_v4();
    clients.lock().unwrap().insert(client_id, tx);

    println!("Client connected: {}", client_id);

    // Task to forward messages from rx to websocket sender
    let send_task = tokio::spawn(async move {
        while let Some(result) = rx.recv().await {
            if sender.send(result.unwrap()).await.is_err() {
                break;
            }
        }
    });

    // Receive messages from client and broadcast to others
    while let Some(Ok(message)) = receiver.next().await {
        if message.is_text() {
            let msg_text = message.to_str().unwrap().to_string();
            println!("Received from {}: {}", client_id, msg_text);

            // Broadcast message to all connected clients
            let clients_guard = clients.lock().unwrap();
            for (id, tx) in clients_guard.iter() {
                if *id != client_id {
                    let _ = tx.send(Ok(Message::text(format!("{}: {}", client_id, msg_text))));
                }
            }
        }
    }

    // Client disconnected
    clients.lock().unwrap().remove(&client_id);
    println!("Client disconnected: {}", client_id);

    send_task.await.unwrap();
}

