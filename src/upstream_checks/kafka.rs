//! Kafka readiness checks topic metadata without subscribing or creating topics.

use std::time::Duration;

use rdkafka::{
    ClientConfig,
    consumer::{BaseConsumer, Consumer},
};

use crate::config::KafkaConfig;

pub(super) async fn is_ready(config: KafkaConfig, budget: Duration) -> bool {
    tokio::task::spawn_blocking(move || check_metadata(&config, budget))
        .await
        .unwrap_or(false)
}

fn check_metadata(config: &KafkaConfig, budget: Duration) -> bool {
    let Ok(consumer) = ClientConfig::new()
        .set("bootstrap.servers", &config.host_addr)
        .set("allow.auto.create.topics", "false")
        .create::<BaseConsumer>()
    else {
        return false;
    };
    let Ok(metadata) = consumer.fetch_metadata(Some(&config.topic), budget)
    else {
        return false;
    };
    !metadata.brokers().is_empty()
        && metadata.topics().iter().any(|topic| {
            topic.name() == config.topic
                && topic.error().is_none()
                && !topic.partitions().is_empty()
                && topic.partitions().iter().all(|partition| {
                    partition.error().is_none() && partition.leader() >= 0
                })
        })
}

#[cfg(test)]
mod tests {
    use rdkafka::mocking::MockCluster;

    use super::*;

    #[tokio::test]
    async fn requires_the_configured_topic() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("alarms", 1, 1).unwrap();
        let mut config = KafkaConfig {
            host_addr: cluster.bootstrap_servers(),
            topic: "alarms".into(),
        };
        let budget = Duration::from_secs(2);
        assert!(is_ready(config.clone(), budget).await);
        config.topic = "not-created".into();
        assert!(!is_ready(config, budget).await);
    }
}
