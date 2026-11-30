//! Live MatrixOne integration coverage for multi-agent edge coordination.

use astra_core::SharedPool;
use astra_services::multi_agent::{
    DatabaseEdgeRegistryService, EdgeRegistrationLease, EdgeRegistryService, HeartbeatError,
};
use std::time::Duration;
use uuid::Uuid;

mod common;

async fn setup_pool() -> SharedPool {
    common::setup_pool().await
}

async fn cleanup_edge(pool: &sqlx::Pool<sqlx::MySql>, user_id: &str, edge_agent_id: &str) {
    let _ = sqlx::query("DELETE FROM edge_agent_registry WHERE user_id = ? AND edge_agent_id = ?")
        .bind(user_id)
        .bind(edge_agent_id)
        .execute(pool)
        .await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne; see module doc"]
async fn edge_registry_register_twice_keeps_registry_id() {
    let shared = setup_pool().await;
    let pool = shared.get().clone();
    let user = format!("it-u-{}", Uuid::new_v4());
    let edge_agent = format!("it-edge-{}", Uuid::new_v4());
    cleanup_edge(&pool, &user, &edge_agent).await;

    let registry = DatabaseEdgeRegistryService::new(pool.clone());
    let first = registry
        .register_or_update(
            &user,
            &edge_agent,
            "transport-a",
            Some("h1"),
            Some("/tmp/a"),
            Some(serde_json::json!({ "k": 1 })),
            Some("ws-1"),
        )
        .await
        .expect("register first edge projection");

    let second = registry
        .register_or_update(
            &user,
            &edge_agent,
            "transport-b",
            Some("h2"),
            Some("/tmp/b"),
            Some(serde_json::json!({ "k": 2 })),
            Some("ws-1"),
        )
        .await
        .expect("update edge projection");

    assert_eq!(second.registry_id, first.registry_id);
    assert_eq!(second.edge_id, "transport-b");
    assert_eq!(second.hostname.as_deref(), Some("h2"));

    registry
        .heartbeat(&user, &edge_agent, "transport-b", None)
        .await
        .expect("heartbeat");

    cleanup_edge(&pool, &user, &edge_agent).await;
}

#[tokio::test]
#[ignore = "ASTRA_TEST_DB_IT=1 and live MatrixOne; see module doc"]
async fn batched_edge_heartbeat_preserves_generation_and_status_boundaries() {
    let shared = setup_pool().await;
    let pool = shared.get();
    let registry = DatabaseEdgeRegistryService::from_shared(&shared).with_batched_heartbeats();
    let owner = format!("it-heartbeats-{}", Uuid::new_v4());

    async fn publish(
        registry: &DatabaseEdgeRegistryService,
        owner: &str,
        agent: &str,
        socket: &str,
    ) -> EdgeRegistrationLease {
        let current = registry
            .register_or_update(owner, agent, socket, None, None, None, None)
            .await
            .unwrap();
        EdgeRegistrationLease {
            current,
            previous: None,
            claim_id: None,
        }
    }

    let mut leases = Vec::new();
    for id in ["alpha", "beta", "gamma", "delta", "epsilon"] {
        leases.push(publish(&registry, &owner, &format!("{owner}-{id}"), "initial").await);
    }
    async fn renew(
        registry: &DatabaseEdgeRegistryService,
        leases: &[EdgeRegistrationLease],
    ) -> Vec<Result<(), HeartbeatError>> {
        futures_util::future::join_all(
            leases
                .iter()
                .map(|lease| registry.heartbeat_connected(lease)),
        )
        .await
    }
    for result in renew(&registry, &leases).await {
        result.unwrap();
    }
    let records = registry.list_by_user(&owner).await.unwrap();
    assert_eq!(records.len(), leases.len());
    assert!(
        records
            .iter()
            .all(|record| record.last_heartbeat_at == records[0].last_heartbeat_at)
    );

    // Lock the greatest primary key below, so the bulk write can lock peers
    // before it waits on the contended row.
    leases.sort_by(|left, right| left.current.registry_id.cmp(&right.current.registry_id));
    let retired = leases.pop().unwrap();
    let retired_agent = &retired.current.edge_agent_id;
    let new = publish(&registry, &owner, retired_agent, "replacement").await;
    assert_eq!(new.current.registry_id, retired.current.registry_id);
    let pinned = registry
        .find_by_user_and_agent(&owner, retired_agent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pinned.edge_id, new.current.edge_id);
    // The stale request cannot renew the replacement. A valid peer in the same
    // batch still succeeds. An old timestamp also exercises the DB-clock cut.
    sqlx::query(
        "UPDATE edge_agent_registry SET last_heartbeat_at = '2000-01-01 00:00:00'
         WHERE user_id = ? AND edge_agent_id = ?",
    )
    .bind(&owner)
    .bind(retired_agent)
    .execute(pool)
    .await
    .unwrap();
    let (old, live) = tokio::join!(
        registry.heartbeat_connected(&retired),
        renew(&registry, &leases),
    );
    assert!(matches!(old, Err(HeartbeatError::Superseded)));
    for result in live {
        result.unwrap();
    }
    let connected = registry
        .list_connected_by_user(&owner)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(connected.len(), leases.len());
    assert!(
        connected
            .iter()
            .all(|row| row.edge_agent_id != *retired_agent)
    );
    assert!(
        registry
            .find_by_user_and_agent(&owner, retired_agent)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        registry
            .find_by_agent_id_and_workspace(retired_agent, None)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        registry.list_by_user(&owner).await.unwrap().len(),
        leases.len()
    );
    let published = registry
        .find_by_user_agent_and_workspace(&owner, retired_agent, None)
        .await
        .unwrap()
        .expect("binding lookup retains the published identity for HTTP");
    assert_eq!(published.edge_id, new.current.edge_id);
    assert!(
        connected
            .iter()
            .all(|row| row.last_heartbeat_at == connected[0].last_heartbeat_at),
        "healthy generations must keep the shared batch timestamp after a partial receipt"
    );

    let mut lock = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT registry_id FROM edge_agent_registry WHERE user_id = ? AND registry_id = ?
         FOR UPDATE",
    )
    .bind(&owner)
    .bind(&new.current.registry_id)
    .fetch_one(&mut *lock)
    .await
    .unwrap();
    let deadline = Duration::from_secs(8);
    let (blocked, independent) = tokio::join!(
        tokio::time::timeout(deadline, registry.heartbeat_connected(&new)),
        tokio::time::timeout(deadline, renew(&registry, &leases)),
    );
    lock.rollback().await.unwrap();
    assert!(!matches!(blocked, Ok(Ok(()))));
    for result in independent.expect("healthy peers renewed within their deadline") {
        result.unwrap();
    }

    leases.push(new);
    let small_pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let busy = small_pool.acquire().await.unwrap();
    let saturated_registry =
        DatabaseEdgeRegistryService::new(small_pool.clone()).with_batched_heartbeats();
    let results = tokio::time::timeout(
        astra_services::multi_agent::edge_registry::EDGE_HEARTBEAT_ATTEMPT_TIMEOUT,
        renew(&saturated_registry, &leases),
    )
    .await
    .expect("pool exhaustion must complete the batch without a second checkout attempt");
    for result in results {
        assert!(
            matches!(result, Err(HeartbeatError::StorageFailure(message))
            if message.contains("checkout timed out"))
        );
    }
    drop(busy);
    small_pool.close().await;
    for lease in &leases {
        cleanup_edge(pool, &owner, &lease.current.edge_agent_id).await;
    }
}
