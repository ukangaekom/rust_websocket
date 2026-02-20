use sqlx::PgPool;
use tokio::sync::broadcast;
use std::sync::Arc;




    // App State
#[derive(Clone)]
pub struct AppState{
    pub _db: PgPool,
    
    pub _broadcaster: broadcast::Sender<Arc<String>>,
}


pub type SharedState = Arc<AppState>;