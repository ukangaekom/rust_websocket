// Importation of crates
use futures_util::{StreamExt, SinkExt};
use tokio::sync::{
    mpsc::{channel},
    broadcast::{Receiver, Sender}};

use std::sync::Arc;
use axum::{
    extract::{
        State,

        ws::{WebSocket, WebSocketUpgrade, Message, Utf8Bytes}
    },
    response::IntoResponse
};
use crate::states::state::SharedState;









// Creating the websocket Hanlder
pub async fn ws_handler(  
        ws: WebSocketUpgrade,
        State(state): State<SharedState>
    ) -> impl IntoResponse{

    ws.on_failed_upgrade(|error| println!("Error Upgrading websocket: {}", error))
        .on_upgrade(move |socket| handle_socket(socket, state._broadcaster.clone()))
}








// BROADCAST COMMUNICATION with tokio select

pub async fn handle_socket(socket: WebSocket, state: Sender<Arc<String>>) {
    let (mut ws_sender, mut ws_receiver) = socket.split();

    // Subscribe to broadcast channel for this client
    let mut rx = state.subscribe();

    loop {
        tokio::select! {
            // 1️⃣ Incoming message from broadcast channel
            msg = rx.recv() => {
                match msg {
                    Ok(msg) => {
                        // Send message to WebSocket
                        let message: String = "We have received your messages".to_string();
                        println!("Broadcasting to client: {}", &msg);
                        if ws_sender.send(Message::Text(Utf8Bytes::from(message.clone()))).await.is_err() {
                            // Client disconnected
                            break;
                        }
                    },
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        // Client is slow, messages skipped
                        eprintln!("Client lagged {} messages", n);
                        continue;
                    },
                    Err(_) => break,
                }
            },

            // 2️⃣ Incoming message from WebSocket
            msg = ws_receiver.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        // Wrap in Arc to broadcast efficiently
                        let arc_msg = Arc::new(text);

                        println!("Received from client: {}", &arc_msg);
                        let _ = state.send(arc_msg.to_string().into());
                    },
                    Some(Ok(Message::Close(_))) | None => {
                        // Client closed
                        break;
                    },
                    _ => continue,
                }
            }
        }
    }

    // Loop exits → client disconnected
    println!("WebSocket closed");
}



// BROADCAST NON PERFORMANT IMPLEMENTATION

// pub async fn handle_socket(socket: WebSocket, state: Sender<String>) {

//     let (mut sender_ws, mut receiver_ws) = socket.split();

//     // SUBSCRIOBE TO BROADCAST CHANNEL (IMPORTANT)
    
//     let mut rx = state.subscribe();

//     let send_task = tokio::spawn(async move {
//         while let Ok(msg) = rx.recv().await{

//             if sender_ws.send(Message::Text(msg.into())).await.is_err(){
//                 break;
//             }
//         }


//     });

//     while let Some(Ok(msg)) = receiver_ws.next().await{
       
//         match msg{
//             Message::Text(data) => {
//                 let _ = state.send(data.to_string());


//                 println!("{:?}",&data.to_string());
//             },

//             Message::Close(_) => break,

//             _ => continue,
//         }
        
//     }

//     send_task.abort();
// }



// CHANNEL COMMUNICATION

// pub async fn handle_socket(mut socket: WebSocket, mut state: <AppState>) {

//     let (mut ws_sender, mut ws_receiver) = socket.split();

//     // BOUNDED CHANNEL (IMPORTANT)
//     let (tx, mut rx) = channel::<ServerMessage>(100);


//     // Writer Task
//     let writer = tokio::spawn(
//         async move {
//             while let Some(msg) = rx.recv().await{

//                 let json = match serde_json::to_string(&msg){
//                     Ok(v) => v,
//                     Err(_) => continue,
//                 };

//                 if ws_sender.send(Message::Text(json)).await.is_err(){
//                     break;
//                 }
//             }
//         }
//     );



//     // Reader Loop

//     while let Some(result) =  ws_receiver.next().await{
//         match result {
//             Ok(Message::Text(text)) => {
//                 match serde_json::from_str::<ClientMessage>(&text){
//                     Ok(client_msg) =>{
//                         println!("send message is {}",client_msg);
//                     }

//                     Err(_)=> {
//                         println!("Invalid Json from")
//                     }
//                 }
//             }
//         }
//     }

//     drop(tx);

//     let _ = writer.await;

// }