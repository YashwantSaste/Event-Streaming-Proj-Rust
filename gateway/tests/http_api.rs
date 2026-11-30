//! Drives a real gateway over HTTP in front of real brokers, all inside the test process.

use std::net::SocketAddr;
use std::time::Duration;

use gateway::gateway_application::{GatewayApplication, RunningGateway};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[path = "../../broker/tests/support/mod.rs"]
mod support;
use support::{TestCluster, eventually};

const ACCESS_TOKEN: &str = "test-access-token";
const PATIENCE: Duration = Duration::from_secs(20);

struct HttpAnswer {
    status: u16,
    body: String,
}

impl HttpAnswer {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body)
            .unwrap_or_else(|error| panic!("'{}' is not JSON: {error}", self.body))
    }

    fn error_code(&self) -> String {
        self.json()["error"]["code"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }
}

/// One HTTP/1.1 request per connection: all a test needs, and no extra dependency.
struct HttpCaller {
    gateway_address: SocketAddr,
    access_token: Option<&'static str>,
}

impl HttpCaller {
    async fn get(&self, path: &str) -> HttpAnswer {
        self.call("GET", path, None).await
    }

    async fn send(&self, method: &str, path: &str, body: Value) -> HttpAnswer {
        self.call(method, path, Some(body)).await
    }

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> HttpAnswer {
        let body = body.map(|json| json.to_string()).unwrap_or_default();
        let authorization = self
            .access_token
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n{authorization}\r\n{body}",
            self.gateway_address,
            body.len()
        );

        let mut connection = TcpStream::connect(self.gateway_address)
            .await
            .expect("the gateway accepts connections");
        connection
            .write_all(request.as_bytes())
            .await
            .expect("the request is sent");
        let mut answer = Vec::new();
        connection
            .read_to_end(&mut answer)
            .await
            .expect("the gateway answers");

        let answer = String::from_utf8(answer).expect("the gateway answers in UTF-8");
        let (head, body) = answer
            .split_once("\r\n\r\n")
            .expect("an HTTP answer has a head and a body");
        let status = head
            .split_whitespace()
            .nth(1)
            .and_then(|status| status.parse().ok())
            .expect("an HTTP answer starts with a status line");
        HttpAnswer {
            status,
            body: body.to_string(),
        }
    }
}

struct GatewayUnderTest {
    cluster: TestCluster,
    gateway: RunningGateway,
}

impl GatewayUnderTest {
    async fn in_front_of(broker_count: u32) -> Self {
        let cluster = TestCluster::start(broker_count).await;
        let settings = cluster.client_settings(&[
            ("gateway.port", "0"),
            ("gateway.access_token", ACCESS_TOKEN),
            ("gateway.metrics_sample_interval_ms", "100"),
            ("gateway.observation_max_age_ms", "50"),
            // A member stays in its group while the test looks at other things between polls.
            ("consumer.session_timeout_ms", "10000"),
        ]);
        let gateway = GatewayApplication::new(settings)
            .start()
            .await
            .expect("the gateway starts");
        Self { cluster, gateway }
    }

    fn operator(&self) -> HttpCaller {
        HttpCaller {
            gateway_address: self.gateway.local_address(),
            access_token: Some(ACCESS_TOKEN),
        }
    }

    fn caller_presenting(&self, access_token: Option<&'static str>) -> HttpCaller {
        HttpCaller {
            gateway_address: self.gateway.local_address(),
            access_token,
        }
    }

    async fn stop(self) {
        self.gateway.shutdown().await;
        self.cluster.stop().await;
    }
}

async fn polled_values(operator: &HttpCaller, consumer_path: &str) -> Vec<String> {
    let polled = operator.get(&format!("{consumer_path}/records")).await;
    let records = polled.json()["records"].take();
    let values = records.as_array().into_iter().flatten();
    values
        .filter_map(|record| record["value"].as_str().map(str::to_string))
        .collect()
}

async fn lag_of_group(operator: &HttpCaller, group_id: &str) -> Option<u64> {
    let groups = operator.get("/api/v1/groups").await.json();
    let group = groups
        .as_array()?
        .iter()
        .find(|group| group["group_id"] == group_id)?;
    group["total_lag"].as_u64()
}

async fn health_with_status(operator: &HttpCaller, expected_status: &str) -> Option<Value> {
    let health = operator.get("/api/v1/health").await.json();
    (health["status"] == expected_status).then_some(health)
}

#[tokio::test(flavor = "multi_thread")]
async fn only_callers_presenting_the_access_token_reach_the_api() {
    let system = GatewayUnderTest::in_front_of(1).await;

    let anonymous = system.caller_presenting(None);
    let rejected = anonymous.get("/api/v1/topics").await;
    assert_eq!(rejected.status, 401);
    assert_eq!(rejected.error_code(), "Unauthorized");
    assert_eq!(anonymous.get("/metrics").await.status, 401);

    let guessing = system.caller_presenting(Some("not-the-token"));
    assert_eq!(guessing.get("/api/v1/health").await.status, 401);

    // A load balancer's probe and the page that asks for the token carry no token themselves.
    assert_eq!(anonymous.get("/healthz").await.status, 200);
    let web_interface = anonymous.get("/").await;
    assert_eq!(web_interface.status, 200);
    assert!(web_interface.body.contains("Event Streaming Console"));

    assert_eq!(system.operator().get("/api/v1/topics").await.status, 200);
    system.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_topic_is_created_changed_written_and_read_over_http() {
    let system = GatewayUnderTest::in_front_of(1).await;
    let operator = system.operator();

    let new_topic = json!({ "name": "orders", "partition_count": 1, "segment_max_bytes": 4096 });
    let created = operator
        .send("POST", "/api/v1/topics", new_topic.clone())
        .await;
    assert_eq!(created.status, 201, "{}", created.body);
    assert_eq!(created.json()["segment_max_bytes"], 4096);
    assert_eq!(created.json()["partitions"][0]["leader"], 1);

    let duplicate = operator.send("POST", "/api/v1/topics", new_topic).await;
    assert_eq!(duplicate.status, 409);
    assert_eq!(duplicate.error_code(), "TopicAlreadyExists");

    let changed = operator
        .send(
            "PATCH",
            "/api/v1/topics/orders",
            json!({ "segment_max_bytes": 8192 }),
        )
        .await;
    assert_eq!(changed.status, 200, "{}", changed.body);
    assert_eq!(changed.json()["segment_max_bytes"], 8192);

    let unsupported_change = json!({ "partition_count": 5 });
    let refused = operator
        .send("PATCH", "/api/v1/topics/orders", unsupported_change)
        .await;
    assert_eq!(refused.status, 400, "{}", refused.body);

    let records = json!({ "records": [
        { "key": "customer-7", "value": "placed" },
        { "value": "AP8=", "encoding": "base64" },
    ]});
    let produced = operator
        .send("POST", "/api/v1/topics/orders/records", records)
        .await;
    assert_eq!(produced.status, 200, "{}", produced.body);
    assert_eq!(
        produced.json()["records"],
        json!([{ "partition": 0, "offset": 0 }, { "partition": 0, "offset": 1 }])
    );

    let fetched = operator
        .get("/api/v1/topics/orders/partitions/0/records?offset=0")
        .await
        .json();
    assert_eq!(fetched["next_offset"], 2);
    assert_eq!(fetched["records"][0]["key"], "customer-7");
    assert_eq!(fetched["records"][0]["value"], "placed");
    assert_eq!(fetched["records"][0]["encoding"], "text");
    // Bytes that are not text come back exactly as they were sent.
    assert_eq!(fetched["records"][1]["value"], "AP8=");
    assert_eq!(fetched["records"][1]["encoding"], "base64");

    let to_unknown_topic = json!({ "records": [{ "value": "lost" }] });
    let not_found = operator
        .send("POST", "/api/v1/topics/missing/records", to_unknown_topic)
        .await;
    assert_eq!(not_found.status, 404, "{}", not_found.body);

    system.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_member_polls_and_commits_over_http() {
    let system = GatewayUnderTest::in_front_of(1).await;
    let operator = system.operator();
    operator
        .send("POST", "/api/v1/topics", json!({ "name": "orders" }))
        .await;
    let three_records =
        json!({ "records": [{ "value": "a" }, { "value": "b" }, { "value": "c" }] });
    operator
        .send("POST", "/api/v1/topics/orders/records", three_records)
        .await;

    let membership =
        json!({ "group_id": "billing", "topics": ["orders"], "auto_offset_reset": "earliest" });
    let opened = operator.send("POST", "/api/v1/consumers", membership).await;
    assert_eq!(opened.status, 201, "{}", opened.body);
    let consumer_id = opened.json()["consumer_id"]
        .as_str()
        .expect("an opened consumer has an id")
        .to_string();
    let consumer_path = format!("/api/v1/consumers/{consumer_id}");

    let mut received = Vec::new();
    let receiving_every_record = async {
        while received.len() < 3 {
            received.extend(polled_values(&operator, &consumer_path).await);
        }
    };
    tokio::time::timeout(PATIENCE, receiving_every_record)
        .await
        .expect("the member receives every record");
    assert_eq!(received, ["a", "b", "c"]);

    let committed = operator
        .send("POST", &format!("{consumer_path}/offsets"), json!({}))
        .await;
    assert_eq!(committed.status, 204, "{}", committed.body);
    eventually("the group has nothing left to read", || async {
        (lag_of_group(&operator, "billing").await? == 0).then_some(())
    })
    .await;

    operator
        .send(
            "POST",
            "/api/v1/topics/orders/records",
            json!({ "records": [{ "value": "d" }] }),
        )
        .await;
    eventually("the group lags by the new record", || async {
        (lag_of_group(&operator, "billing").await? == 1).then_some(())
    })
    .await;

    assert_eq!(
        operator.call("DELETE", &consumer_path, None).await.status,
        204
    );
    let after_closing = operator.get(&format!("{consumer_path}/records")).await;
    assert_eq!(after_closing.status, 404, "{}", after_closing.body);

    system.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broker_is_inspected_and_its_configuration_file_replaced_over_http() {
    let system = GatewayUnderTest::in_front_of(1).await;
    let operator = system.operator();

    let brokers = operator.get("/api/v1/brokers").await.json();
    assert_eq!(brokers[0]["id"], 1);
    assert_eq!(brokers[0]["is_alive"], true);
    assert_eq!(brokers[0]["status"]["metadata_is_current"], true);

    let logs = operator.get("/api/v1/brokers/1/logs?level=ERROR").await;
    assert_eq!(logs.status, 200, "{}", logs.body);
    assert!(logs.json().is_array());

    let configuration = operator.get("/api/v1/brokers/1/configuration").await.json();
    assert_eq!(configuration["effective_settings"]["broker.id"], "1");

    let malformed = json!({ "content": "[broker\nid = " });
    let refused = operator
        .send("PUT", "/api/v1/brokers/1/configuration", malformed)
        .await;
    assert_eq!(refused.status, 400, "{}", refused.body);

    let replacement = "[broker]\nid = 1\n# replaced over HTTP\n";
    let saved = operator
        .send(
            "PUT",
            "/api/v1/brokers/1/configuration",
            json!({ "content": replacement }),
        )
        .await;
    assert_eq!(saved.status, 204, "{}", saved.body);
    let stored_file = std::fs::read_to_string(system.cluster.broker_configuration_file(1))
        .expect("the broker keeps its configuration file");
    assert_eq!(stored_file, replacement);

    let unknown_broker = operator.get("/api/v1/brokers/9/logs").await;
    assert_eq!(unknown_broker.status, 404, "{}", unknown_broker.body);

    system.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn health_and_metrics_show_a_stopped_broker_and_refused_writes() {
    let mut system = GatewayUnderTest::in_front_of(3).await;
    let operator = system.operator();
    let fully_replicated = json!({
        "name": "orders", "partition_count": 2, "replication_factor": 3, "min_in_sync_replicas": 3,
    });
    let created = operator
        .send("POST", "/api/v1/topics", fully_replicated)
        .await;
    assert_eq!(created.status, 201, "{}", created.body);

    eventually("the cluster is healthy", || {
        health_with_status(&operator, "healthy")
    })
    .await;

    system.cluster.stop_broker(3).await;

    // Every replica must acknowledge a write to this topic, so losing one stops its writes.
    let health = eventually("the lost replica is noticed", || {
        health_with_status(&operator, "unavailable")
    })
    .await;
    assert_eq!(health["brokers_alive"], 2);
    assert_eq!(health["brokers_total"], 3);
    assert_eq!(health["offline_partitions"], 0);
    assert_eq!(health["under_replicated_partitions"], 2);
    assert_eq!(health["partitions_below_min_in_sync"], 2);

    let relaxed = operator
        .send(
            "PATCH",
            "/api/v1/topics/orders",
            json!({ "min_in_sync_replicas": 2 }),
        )
        .await;
    assert_eq!(relaxed.status, 200, "{}", relaxed.body);
    let health = eventually("writes are accepted again", || {
        health_with_status(&operator, "degraded")
    })
    .await;
    assert_eq!(health["partitions_below_min_in_sync"], 0);

    let prometheus = operator.get("/metrics").await;
    assert_eq!(prometheus.status, 200);
    assert!(
        prometheus.body.contains("eventstream_brokers_alive 2"),
        "{}",
        prometheus.body
    );
    assert!(
        prometheus
            .body
            .contains("eventstream_partitions_under_replicated 2")
    );

    let history = eventually("the stopped broker shows in the history", || async {
        let history = operator.get("/api/v1/metrics/history").await.json();
        let latest_sample = history["samples"].as_array()?.last()?.clone();
        (latest_sample["brokers_alive"] == 2).then_some(history)
    })
    .await;
    assert_eq!(history["sample_interval_ms"], 100);

    let csv = operator.get("/api/v1/metrics/history?format=csv").await;
    let header = csv.body.lines().next().unwrap_or_default();
    assert!(header.starts_with("timestamp_ms,records_in_per_second"));
    assert!(csv.body.lines().count() > 1);

    system.stop().await;
}
