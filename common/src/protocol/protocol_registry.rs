use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::protocol_error::ProtocolError;
use crate::protocol::serde_wire_protocol::{BinaryFormat, JsonFormat, SerdeWireProtocol};
use crate::protocol::wire_protocol::WireProtocol;

/// The wire protocols a process can speak, looked up by the name a connection announces.
#[derive(Clone, Default)]
pub struct ProtocolRegistry {
    protocols: BTreeMap<String, Arc<dyn WireProtocol>>,
}

impl ProtocolRegistry {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn with_built_in_protocols() -> Self {
        Self::empty()
            .with(SerdeWireProtocol::new(BinaryFormat))
            .with(SerdeWireProtocol::new(JsonFormat))
    }

    /// Adds a protocol, replacing any protocol already registered under the same name.
    pub fn with(mut self, protocol: impl WireProtocol) -> Self {
        self.register(Arc::new(protocol));
        self
    }

    pub fn register(&mut self, protocol: Arc<dyn WireProtocol>) {
        self.protocols.insert(protocol.name().to_string(), protocol);
    }

    pub fn resolve(&self, name: &str) -> Result<Arc<dyn WireProtocol>, ProtocolError> {
        self.protocols.get(name).cloned().ok_or_else(|| {
            ProtocolError::new(format!(
                "Unknown wire protocol '{name}', available protocols: {}",
                self.names().join(", ")
            ))
        })
    }

    pub fn restricted_to(&self, names: &[String]) -> Result<Self, ProtocolError> {
        let mut restricted = Self::empty();
        for name in names {
            restricted.register(self.resolve(name)?);
        }
        Ok(restricted)
    }

    pub fn names(&self) -> Vec<&str> {
        self.protocols.keys().map(String::as_str).collect()
    }
}
