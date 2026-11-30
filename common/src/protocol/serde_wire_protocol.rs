use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::protocol_error::ProtocolError;
use crate::protocol::request::Request;
use crate::protocol::response::Response;
use crate::protocol::wire_protocol::WireProtocol;
use crate::serialization::CompactBinary;

pub const BINARY_PROTOCOL_NAME: &str = "binary";
pub const JSON_PROTOCOL_NAME: &str = "json";

/// The short path to a custom protocol: describe how one value is serialized and
/// [`SerdeWireProtocol`] derives the whole [`WireProtocol`] from it.
pub trait SerdeFormat: Send + Sync + 'static {
    fn name(&self) -> &str;

    fn serialize<T: Serialize>(&self, message: &T) -> Result<Vec<u8>, ProtocolError>;

    fn deserialize<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, ProtocolError>;
}

pub struct SerdeWireProtocol<F: SerdeFormat> {
    format: F,
}

impl<F: SerdeFormat> SerdeWireProtocol<F> {
    pub fn new(format: F) -> Self {
        Self { format }
    }
}

impl<F: SerdeFormat> WireProtocol for SerdeWireProtocol<F> {
    fn name(&self) -> &str {
        self.format.name()
    }

    fn encode_request(&self, request: &Request) -> Result<Vec<u8>, ProtocolError> {
        self.format.serialize(request)
    }

    fn decode_request(&self, frame: &[u8]) -> Result<Request, ProtocolError> {
        self.format.deserialize(frame)
    }

    fn encode_response(&self, response: &Response) -> Result<Vec<u8>, ProtocolError> {
        self.format.serialize(response)
    }

    fn decode_response(&self, frame: &[u8]) -> Result<Response, ProtocolError> {
        self.format.deserialize(frame)
    }
}

pub struct BinaryFormat;

impl SerdeFormat for BinaryFormat {
    fn name(&self) -> &str {
        BINARY_PROTOCOL_NAME
    }

    fn serialize<T: Serialize>(&self, message: &T) -> Result<Vec<u8>, ProtocolError> {
        CompactBinary::encode(message)
    }

    fn deserialize<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, ProtocolError> {
        CompactBinary::decode(bytes)
    }
}

pub struct JsonFormat;

impl SerdeFormat for JsonFormat {
    fn name(&self) -> &str {
        JSON_PROTOCOL_NAME
    }

    fn serialize<T: Serialize>(&self, message: &T) -> Result<Vec<u8>, ProtocolError> {
        serde_json::to_vec(message)
            .map_err(|error| ProtocolError::with_cause("Failed to encode JSON message", error))
    }

    fn deserialize<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, ProtocolError> {
        serde_json::from_slice(bytes)
            .map_err(|error| ProtocolError::with_cause("Failed to decode JSON message", error))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::models::cluster::{
        BrokerMetadata, ClusterMetadata, PartitionMetadata, TopicMetadata,
    };
    use crate::models::identifiers::{BrokerId, LeaderEpoch, Offset, Timestamp};
    use crate::models::record::{Record, RecordKey, RecordPayload};
    use crate::models::topic::TopicConfiguration;
    use crate::protocol::protocol_registry::ProtocolRegistry;
    use crate::protocol::response::{FetchResponse, MetadataResponse, ResponsePayload};

    fn metadata_response() -> ResponsePayload {
        let broker = BrokerMetadata {
            address: "broker-1.example.com:9092".parse().unwrap(),
            is_alive: true,
        };
        let topic = TopicMetadata {
            configuration: TopicConfiguration {
                partition_count: 1,
                replication_factor: 1,
                min_in_sync_replicas: 1,
                unclean_leader_election: false,
                segment_max_bytes: 1024,
            },
            partitions: vec![PartitionMetadata {
                replicas: vec![BrokerId::new(1)],
                in_sync_replicas: vec![BrokerId::new(1)],
                in_sync_replicas_version: 4,
                leader: Some(BrokerId::new(1)),
                leader_epoch: LeaderEpoch::new(3),
            }],
        };
        ResponsePayload::Metadata(MetadataResponse {
            controller_id: Some(BrokerId::new(1)),
            cluster: Arc::new(ClusterMetadata {
                version: 7,
                brokers: [(BrokerId::new(1), broker)].into(),
                topics: [("orders".parse().unwrap(), topic)].into(),
            }),
        })
    }

    fn fetch_response() -> ResponsePayload {
        ResponsePayload::Fetch(FetchResponse {
            records: vec![Record {
                offset: Offset::new(41),
                leader_epoch: LeaderEpoch::new(2),
                timestamp: Timestamp::new(1_700_000_000_000),
                key: Some(RecordKey::new("customer-7")),
                payload: RecordPayload::new(vec![0, 159, 255]),
            }],
            high_watermark: Offset::new(42),
        })
    }

    #[test]
    fn every_built_in_protocol_restores_what_it_encoded() {
        let protocols = ProtocolRegistry::with_built_in_protocols();
        for name in [BINARY_PROTOCOL_NAME, JSON_PROTOCOL_NAME] {
            let protocol = protocols.resolve(name).unwrap();
            for payload in [metadata_response(), fetch_response()] {
                let response = Response {
                    correlation_id: 9,
                    payload,
                };

                let frame = protocol.encode_response(&response).unwrap();

                assert_eq!(
                    protocol.decode_response(&frame).unwrap(),
                    response,
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn a_frame_in_another_protocol_is_rejected_instead_of_misread() {
        let protocols = ProtocolRegistry::with_built_in_protocols();
        let json = protocols.resolve(JSON_PROTOCOL_NAME).unwrap();
        let binary = protocols.resolve(BINARY_PROTOCOL_NAME).unwrap();
        let request = Request {
            correlation_id: 1,
            payload: crate::protocol::request::RequestPayload::Metadata,
        };

        let json_frame = json.encode_request(&request).unwrap();

        assert!(binary.decode_request(&json_frame).is_err());
    }

    #[test]
    fn names_that_break_the_naming_rules_are_rejected_when_decoding() {
        let json = ProtocolRegistry::with_built_in_protocols()
            .resolve(JSON_PROTOCOL_NAME)
            .unwrap();
        let request_for_invalid_topic = br#"{"correlation_id":1,"payload":{"ListOffsets":{"partition":{"topic":"../etc","partition_id":0}}}}"#;

        assert!(json.decode_request(request_for_invalid_topic).is_err());
    }
}
