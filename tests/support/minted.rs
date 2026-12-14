//! What a token agency mints itself is checked for: the policy's prefix ahead of its random part, and the shared
//! secret shapes finding it by that prefix as one run of the `sk-key` shape.

use bmo_secret_shapes::{Found, MARKER, redact};
use policy::minted_tokens::MINTED_TOKENS;

/// Fails unless `token` is a minted token the shared secret shapes find whole.
pub fn assert_minted(token: &str) {
  assert!(token.starts_with(&MINTED_TOKENS.prefix), "a minted token starts with the prefix");

  let redacted = redact(token, MARKER);

  assert_eq!(
    redacted.found,
    vec![Found {
      shape: "sk-key",
      runs: 1
    }]
  );
  assert_eq!(redacted.text, MARKER, "the shape takes the whole token");
}
