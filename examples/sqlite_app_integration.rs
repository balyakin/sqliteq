use serde_json::json;
use sqliteq::{EnqueueOptions, Sqliteq};

#[tokio::main]
async fn main() -> sqliteq::Result<()> {
    let sqliteq = Sqliteq::open("app.db").await?;
    let queue = sqliteq.queue("reports");
    let options = EnqueueOptions {
        priority: 10,
        max_retries: 5,
        ..EnqueueOptions::default()
    };

    queue.enqueue_with(json!({ "kind": "daily" }), options).await?;

    Ok(())
}
