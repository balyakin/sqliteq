use rusqlite::params;
use serde_json::json;
use sqliteq::Sqliteq;

#[tokio::main]
async fn main() -> sqliteq::Result<()> {
    let sqliteq = Sqliteq::open("transactional.db").await?;
    let queue = sqliteq.queue("emails");
    let connection = sqliteq.connection()?;

    connection.execute("CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, total INTEGER NOT NULL)", [])?;

    sqliteq
        .transaction(|transaction| {
            transaction.execute("INSERT INTO orders (id, total) VALUES (?1, ?2)", params![42, 99])?;
            queue.enqueue_in_tx(transaction, json!({ "order_id": 42 }))?;
            Ok(())
        })
        .await?;

    Ok(())
}
