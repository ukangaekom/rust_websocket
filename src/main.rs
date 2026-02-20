// Initialization  of Modules
mod routes;
mod websocket;
mod states;


// Importation of Modules
use axum::{
     routing::get, Router
};
use tokio::time::Duration;
use sqlx::{postgres::PgPoolOptions};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use std::{env, sync::Arc};
use crate::websocket::socket::ws_handler;
use crate::states::state::{SharedState, AppState};







#[tokio::main]
async fn main() {


     // Loading of Enviromental variables and connections

    dotenvy::dotenv().ok();

    let db_url= env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    // Creation of database connection pool
    let pool = PgPoolOptions::new()
        .min_connections(10)              // warm pool
        .max_connections(200)             // scale limit (important!)
        .acquire_timeout(Duration::from_secs(5))
        .idle_timeout(Duration::from_secs(300))
        .max_lifetime(Duration::from_secs(1800))
        .connect(&db_url)
        .await
        .expect("Failed to create pool");

    // Runing of Migration
    sqlx::migrate!().run(&pool).await.expect("Migration Failed");

    // Websocket Broadcaster
    let (tx, _rx) = broadcast::channel(10_000);



    let _app_state: SharedState = Arc::new(AppState { _db: pool, _broadcaster: tx});

    let app = Router::new()
        .route("/ws", get(ws_handler))
        .with_state(_app_state.clone());

    let listener = TcpListener::bind("0.0.0.0:3000").await.unwrap();


    println!("Ws listnening on port 3000");
    

    axum::serve(listener, app).await.unwrap();
}

