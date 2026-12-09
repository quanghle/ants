//! The database: SQLite or PostgreSQL behind one set of queries, chosen by its URL.

use anyhow::{Result, ensure};
use sqlx::{
    AnyPool, AssertSqlSafe, Column, Executor, Row, TypeInfo,
    any::{AnyPoolOptions, install_default_drivers},
};

/// Every table, referenced ones first.
const TABLES: [&str; 10] = [
    "repos",
    "pulls",
    "comments",
    "checks",
    "jobs",
    "trial_checks",
    "queue",
    "gate_checks",
    "deliveries",
    "signing_keys",
];

/// Open the database at `url` and bring its schema up to date.
pub async fn open(url: &str) -> Result<AnyPool> {
    install_default_drivers();
    let sqlite = url.starts_with("sqlite:");
    let url = if sqlite && !url.contains('?') { format!("{url}?mode=rwc") } else { url.to_owned() };
    // SQLite takes one writer at a time: a single connection queues here instead of failing as busy.
    let mut options = AnyPoolOptions::new().max_connections(if sqlite { 1 } else { 10 });
    if sqlite {
        options = options.after_connect(|db, _| {
            Box::pin(async move {
                db.execute("PRAGMA journal_mode = WAL").await?;
                db.execute("PRAGMA foreign_keys = ON").await?;
                db.execute("PRAGMA busy_timeout = 5000").await?;
                Ok(())
            })
        });
    }
    let db = options.connect(&url).await?;
    sqlx::migrate!().run(&db).await?;
    Ok(db)
}

/// Copy everything from one database into another, empty one, all or nothing. Returns the rows copied.
pub async fn copy(from: &AnyPool, to: &AnyPool) -> Result<usize> {
    let mut read = from.begin().await?;
    let mut write = to.begin().await?;
    let mut copied = 0;
    for table in TABLES {
        let count = format!("SELECT COUNT(*) FROM {table}");
        let there: i64 = sqlx::query_scalar(AssertSqlSafe(count)).fetch_one(&mut *write).await?;
        ensure!(there == 0, "the target's table {table} is not empty");
        let rows = sqlx::query(AssertSqlSafe(format!("SELECT * FROM {table}"))).fetch_all(&mut *read).await?;
        for row in &rows {
            let names: Vec<_> = row.columns().iter().map(Column::name).collect();
            let slots: Vec<_> = (1..=names.len()).map(|n| format!("${n}")).collect();
            let insert = format!("INSERT INTO {table} ({}) VALUES ({})", names.join(", "), slots.join(", "));
            let mut query = sqlx::query(AssertSqlSafe(insert));
            for column in row.columns() {
                let at = column.ordinal();
                query = match column.type_info().name() {
                    "BIGINT" => query.bind(row.try_get::<i64, _>(at)?),
                    _ => query.bind(row.try_get::<String, _>(at)?),
                };
            }
            query.execute(&mut *write).await?;
        }
        copied += rows.len();
    }
    write.commit().await?;
    Ok(copied)
}
