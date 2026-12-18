//! Where this consumer reads its reference data (ingest architecture spec
//! §11.2, plan 4.4): the active tracked trains and the STANOX/CRS table,
//! from Postgres directly: the view `ingest_active_tracked_trains` (no user
//! ids) and `stanox_crs`, as the `trust_consumer` role.
//!
//! The reads share the sink's one `DATABASE_URL` ([`Config::database_url`])
//! and the one pool `main.rs` connects. Release B (ingest phase 5) removed
//! the api's `/private` GETs these replaced, and release D the
//! `TRACKED_TRAINS_SOURCE` / `STANOX_CRS_SOURCE` switches.
//!
//! [`Config::database_url`]: crate::config::Config::database_url

use common::{StanoxCrsRecord, TrackedTrainRef};

/// The two reference reads, from the consumer's one pool.
pub(crate) struct Reads<'a> {
    pub pool: &'a sqlx::PgPool,
}

impl Reads<'_> {
    /// The active tracked trains (the view `ingest_active_tracked_trains`).
    pub(crate) async fn tracked_trains(&self) -> anyhow::Result<Vec<TrackedTrainRef>> {
        ds_store::reads::list_active_tracked_trains(self.pool).await
    }

    /// `trains.id` of every train a journey leg is bound to (the `pinned`
    /// column of `ingest_active_tracked_trains`, ds-core v0.22.6). Read
    /// only when `TRUST_CAPTURE_PINNED_BODIES` is on, so a database without
    /// the column is never asked for it.
    pub(crate) async fn pinned_trains(&self) -> anyhow::Result<std::collections::HashSet<i64>> {
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT trains_id FROM ingest_active_tracked_trains \
             WHERE pinned AND trains_id IS NOT NULL",
        )
        .fetch_all(self.pool)
        .await?;
        Ok(ids.into_iter().collect())
    }

    /// The live STANOX/CRS table.
    pub(crate) async fn stanox_crs(&self) -> anyhow::Result<Vec<StanoxCrsRecord>> {
        ds_store::reads::list_stanox_crs(self.pool).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reads go to the view and `stanox_crs`.
    #[sqlx::test(migrator = "ds_store::migrate::MIGRATOR")]
    #[ignore = "needs DATABASE_URL (a role that can create databases)"]
    async fn the_reads_read_postgres(pool: sqlx::PgPool) {
        sqlx::query(
            "INSERT INTO stanox_crs (stanox, crs, tiploc, station_name, source_sequence) \
             VALUES ('87219', 'CLJ', 'CLPHMJN', 'Clapham Junction', 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let reads = Reads { pool: &pool };
        assert!(reads.tracked_trains().await.unwrap().is_empty());
        let stanox = reads.stanox_crs().await.unwrap();
        assert_eq!(stanox.len(), 1);
        assert_eq!(stanox[0].crs, "CLJ");
    }

    /// Only a train a journey leg is bound to is pinned: one of two
    /// tracked trains is, an unlinked pending subscription is not listed.
    #[sqlx::test(migrator = "ds_store::migrate::MIGRATOR")]
    #[ignore = "needs DATABASE_URL (a role that can create databases)"]
    async fn pinned_trains_are_the_trains_a_journey_leg_is_bound_to(pool: sqlx::PgPool) {
        sqlx::query("INSERT INTO users (id) VALUES ('u-pin')")
            .execute(&pool)
            .await
            .unwrap();
        let mut ids = Vec::new();
        for uid in ["P11111", "P22222"] {
            let trains_id: i64 = sqlx::query_scalar(
                "INSERT INTO trains (train_uid, service_date) VALUES ($1, CURRENT_DATE) RETURNING id",
            )
            .bind(uid)
            .fetch_one(&pool)
            .await
            .unwrap();
            let subscription: i64 = sqlx::query_scalar(
                "INSERT INTO train_subscriptions (user_id, service_date, trains_id, resolution_status) \
                 VALUES ('u-pin', CURRENT_DATE, $1, 'schedule_matched') RETURNING id",
            )
            .bind(trains_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            ids.push((trains_id, subscription));
        }
        let journey: i64 =
            sqlx::query_scalar("INSERT INTO journeys (user_id) VALUES ('u-pin') RETURNING id")
                .fetch_one(&pool)
                .await
                .unwrap();
        sqlx::query(
            "INSERT INTO journey_legs (journey_id, leg_order, service_date, train_subscription_id) \
             VALUES ($1, 1, CURRENT_DATE, $2)",
        )
        .bind(journey)
        .bind(ids[0].1)
        .execute(&pool)
        .await
        .unwrap();
        let reads = Reads { pool: &pool };
        assert_eq!(reads.tracked_trains().await.unwrap().len(), 2);
        assert_eq!(
            reads.pinned_trains().await.unwrap(),
            std::collections::HashSet::from([ids[0].0])
        );
    }
}
