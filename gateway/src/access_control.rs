use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::header::AUTHORIZATION;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::api_error::ApiError;

const BEARER_PREFIX: &str = "Bearer ";
const GENERATED_TOKEN_BYTES: usize = 24;

/// The shared secret a caller presents as `Authorization: Bearer <token>`.
pub struct AccessToken {
    secret: String,
    was_generated: bool,
}

impl AccessToken {
    /// Uses the configured token, or creates a random one that lasts until the gateway stops.
    pub fn configured_or_generated(configured: Option<String>) -> std::io::Result<Self> {
        match configured {
            Some(secret) => Ok(Self {
                secret,
                was_generated: false,
            }),
            None => {
                let mut random = [0_u8; GENERATED_TOKEN_BYTES];
                getrandom::getrandom(&mut random).map_err(std::io::Error::other)?;
                let secret = random.iter().map(|byte| format!("{byte:02x}")).collect();
                Ok(Self {
                    secret,
                    was_generated: true,
                })
            }
        }
    }

    pub fn secret(&self) -> &str {
        &self.secret
    }

    pub fn was_generated(&self) -> bool {
        self.was_generated
    }

    /// Compares every byte whatever the outcome, so the time taken reveals nothing about
    /// how much of a guess was right.
    pub fn permits(&self, presented: &str) -> bool {
        let expected = self.secret.as_bytes();
        let presented = presented.as_bytes();
        let differing_bits = expected
            .iter()
            .zip(presented.iter().chain(std::iter::repeat(&0)))
            .fold(0_u8, |differences, (expected, presented)| {
                differences | (expected ^ presented)
            });
        differing_bits == 0 && expected.len() == presented.len()
    }

    pub async fn require(
        State(access_token): State<Arc<AccessToken>>,
        request: Request,
        next: Next,
    ) -> Response {
        let presented = request
            .headers()
            .get(AUTHORIZATION)
            .and_then(|header| header.to_str().ok())
            .and_then(|header| header.strip_prefix(BEARER_PREFIX));

        match presented {
            Some(presented) if access_token.permits(presented) => next.run(request).await,
            _ => ApiError::unauthorized().into_response(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_exact_token_is_permitted() {
        let token = AccessToken::configured_or_generated(Some("s3cret".to_string())).unwrap();

        assert!(token.permits("s3cret"));
        assert!(!token.permits("s3cre"));
        assert!(!token.permits("s3cret-and-more"));
        assert!(!token.permits(""));
    }

    #[test]
    fn generated_tokens_are_long_and_differ_between_starts() {
        let first = AccessToken::configured_or_generated(None).unwrap();
        let second = AccessToken::configured_or_generated(None).unwrap();

        assert!(first.was_generated());
        assert_eq!(first.secret().len(), GENERATED_TOKEN_BYTES * 2);
        assert_ne!(first.secret(), second.secret());
    }
}
