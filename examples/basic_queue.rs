use serde_json::json;
use sqliteq::Sqliteq;

#[tokio::main]
async fn main() -> sqliteq::Result<()> {
    let sqliteq = Sqliteq::open("basic_queue.db").await?;
    let queue = sqliteq.queue("emails");

    queue.enqueue(json!({ "to": "alice@example.com" })).await?;
    let job = queue.claim("worker-1").await?;
    println!("claimed job {}: {}", job.id, job.payload);
    job.ack().await?;

    Ok(())
}
