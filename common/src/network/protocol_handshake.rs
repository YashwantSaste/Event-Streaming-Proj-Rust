use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::network_error::NetworkError;
use crate::protocol::protocol_registry::ProtocolRegistry;
use crate::protocol::wire_protocol::WireProtocol;

const PREAMBLE_MAGIC: [u8; 3] = *b"ESP";

/// Increase this whenever a request, a response, or a model inside them changes shape.
/// Builds that would misread each other's frames then refuse to connect instead.
pub const MESSAGE_SCHEMA_VERSION: u8 = 1;

const ACCEPTED: u8 = 0;
const UNKNOWN_PROTOCOL: u8 = 1;
const INCOMPATIBLE_SCHEMA: u8 = 2;

/// The first exchange on every connection: the client names the wire protocol it will speak
/// and the broker accepts or rejects it. This is the only part of the wire that is fixed.
pub struct ProtocolHandshake;

impl ProtocolHandshake {
    pub async fn propose<S>(stream: &mut S, protocol_name: &str) -> Result<(), NetworkError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let name_length = u8::try_from(protocol_name.len()).map_err(|_| {
            NetworkError::new(format!("Wire protocol name '{protocol_name}' is too long"))
        })?;

        let mut preamble = Vec::with_capacity(PREAMBLE_MAGIC.len() + 2 + protocol_name.len());
        preamble.extend_from_slice(&PREAMBLE_MAGIC);
        preamble.push(MESSAGE_SCHEMA_VERSION);
        preamble.push(name_length);
        preamble.extend_from_slice(protocol_name.as_bytes());
        stream
            .write_all(&preamble)
            .await
            .map_err(|error| NetworkError::with_cause("Failed to propose wire protocol", error))?;

        let verdict = stream.read_u8().await.map_err(|error| {
            NetworkError::with_cause("Broker closed the connection during the handshake", error)
        })?;
        match verdict {
            ACCEPTED => Ok(()),
            INCOMPATIBLE_SCHEMA => Err(Self::incompatible_schema("The broker")),
            _ => Err(NetworkError::new(format!(
                "Broker does not accept wire protocol '{protocol_name}'"
            ))),
        }
    }

    pub async fn accept<S>(
        stream: &mut S,
        accepted_protocols: &ProtocolRegistry,
    ) -> Result<Arc<dyn WireProtocol>, NetworkError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let unreadable =
            |error| NetworkError::with_cause("Failed to read the connection preamble", error);

        let mut magic = [0_u8; PREAMBLE_MAGIC.len()];
        stream.read_exact(&mut magic).await.map_err(unreadable)?;
        if magic != PREAMBLE_MAGIC {
            return Err(NetworkError::new(
                "Connection did not start with the protocol preamble",
            ));
        }

        let schema_version = stream.read_u8().await.map_err(unreadable)?;
        let name_length = stream.read_u8().await.map_err(unreadable)?;
        let mut name = vec![0_u8; usize::from(name_length)];
        stream.read_exact(&mut name).await.map_err(unreadable)?;

        let protocol = if schema_version == MESSAGE_SCHEMA_VERSION {
            String::from_utf8(name)
                .map_err(|_| NetworkError::new("Wire protocol name is not UTF-8"))
                .and_then(|name| {
                    accepted_protocols
                        .resolve(&name)
                        .map_err(NetworkError::from)
                })
        } else {
            Err(Self::incompatible_schema("The client"))
        };
        let verdict = match &protocol {
            Ok(_) => ACCEPTED,
            Err(_) if schema_version != MESSAGE_SCHEMA_VERSION => INCOMPATIBLE_SCHEMA,
            Err(_) => UNKNOWN_PROTOCOL,
        };

        stream
            .write_u8(verdict)
            .await
            .map_err(|error| NetworkError::with_cause("Failed to answer the handshake", error))?;
        protocol
    }

    fn incompatible_schema(peer: &str) -> NetworkError {
        NetworkError::new(format!(
            "{peer} was built with a different message schema than version {MESSAGE_SCHEMA_VERSION}; \
             run the same release on both sides"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::serde_wire_protocol::{BINARY_PROTOCOL_NAME, JSON_PROTOCOL_NAME};

    async fn handshake(proposed_protocol: &str, accepted: &[&str]) -> Result<(), NetworkError> {
        let accepted_names: Vec<String> = accepted.iter().map(ToString::to_string).collect();
        let accepted_protocols = ProtocolRegistry::with_built_in_protocols()
            .restricted_to(&accepted_names)
            .unwrap();
        let (mut client_end, mut broker_end) = tokio::io::duplex(64);

        let (proposal, acceptance) = tokio::join!(
            ProtocolHandshake::propose(&mut client_end, proposed_protocol),
            ProtocolHandshake::accept(&mut broker_end, &accepted_protocols),
        );
        assert_eq!(proposal.is_ok(), acceptance.is_ok());
        proposal
    }

    #[tokio::test]
    async fn a_protocol_is_agreed_on_only_when_the_broker_accepts_it() {
        let accepted = handshake(
            JSON_PROTOCOL_NAME,
            &[BINARY_PROTOCOL_NAME, JSON_PROTOCOL_NAME],
        );
        let rejected = handshake(JSON_PROTOCOL_NAME, &[BINARY_PROTOCOL_NAME]);

        assert!(accepted.await.is_ok());
        let rejection = rejected.await.unwrap_err();
        assert!(
            rejection
                .message()
                .contains("does not accept wire protocol 'json'")
        );
    }

    #[tokio::test]
    async fn a_peer_built_with_another_message_schema_is_turned_away() {
        let accepted_protocols = ProtocolRegistry::with_built_in_protocols();
        let (mut client_end, mut broker_end) = tokio::io::duplex(64);
        let mut preamble_of_other_build = PREAMBLE_MAGIC.to_vec();
        preamble_of_other_build.push(MESSAGE_SCHEMA_VERSION + 1);
        preamble_of_other_build.push(BINARY_PROTOCOL_NAME.len() as u8);
        preamble_of_other_build.extend_from_slice(BINARY_PROTOCOL_NAME.as_bytes());
        client_end
            .write_all(&preamble_of_other_build)
            .await
            .unwrap();

        let acceptance = ProtocolHandshake::accept(&mut broker_end, &accepted_protocols).await;

        assert!(acceptance.is_err());
        assert_eq!(client_end.read_u8().await.unwrap(), INCOMPATIBLE_SCHEMA);
    }
}
