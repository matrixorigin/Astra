use base64::{
    Engine as _,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use fernet::Fernet;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::env;

type HmacSha256 = Hmac<Sha256>;
const PROVIDER_MEMORY_SCOPE_DOMAIN: &str = "astra.workspace-memory-session.v1";

pub(super) fn sha256_hex(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

#[derive(Clone)]
pub struct FernetTokenEncryptor {
    fernet: Fernet,
    digest_key: [u8; 32],
}

impl FernetTokenEncryptor {
    fn provider_memory_scope_value(
        user: &str,
        session: &str,
        provider: &str,
        workspace: &str,
    ) -> String {
        serde_json::json!([user, session, provider, workspace]).to_string()
    }

    pub(crate) fn sign_provider_memory_scope(
        &self,
        user: &str,
        session: &str,
        provider: &str,
        workspace: &str,
    ) -> String {
        self.keyed_digest(
            PROVIDER_MEMORY_SCOPE_DOMAIN,
            &Self::provider_memory_scope_value(user, session, provider, workspace),
        )
    }

    pub(crate) fn verify_provider_memory_scope(
        &self,
        user: &str,
        session: &str,
        provider: &str,
        workspace: &str,
        proof: &str,
    ) -> bool {
        self.verify_keyed_digest(
            PROVIDER_MEMORY_SCOPE_DOMAIN,
            &Self::provider_memory_scope_value(user, session, provider, workspace),
            proof,
        )
    }
    pub fn from_env() -> Result<Self, String> {
        Self::from_key(None)
    }

    /// Create from an explicit key, or fall back to `ASTRA_TOKEN_ENCRYPTION_KEY` when `None`.
    pub fn from_key(key: Option<&str>) -> Result<Self, String> {
        match key {
            Some(k) => Self::new(k),
            None => {
                let k = env::var("ASTRA_TOKEN_ENCRYPTION_KEY").map_err(|_| {
                    "ASTRA_TOKEN_ENCRYPTION_KEY environment variable must be set.".to_string()
                })?;
                Self::new(&k)
            }
        }
    }

    pub fn new(secret_key: &str) -> Result<Self, String> {
        let digest_key: [u8; 32] = Sha256::digest(secret_key.as_bytes()).into();
        let derived_key = derive_fernet_key(secret_key);
        let fernet = Fernet::new(&derived_key)
            .ok_or_else(|| "failed to initialize fernet token encryptor".to_string())?;
        Ok(Self { fernet, digest_key })
    }

    pub fn encrypt(&self, plaintext: &str) -> Result<String, String> {
        Ok(self.fernet.encrypt(plaintext.as_bytes()))
    }

    pub fn decrypt(&self, ciphertext: &str) -> Result<String, String> {
        let bytes = self
            .fernet
            .decrypt(ciphertext)
            .map_err(|e| format!("decryption failed: {}", e))?;
        String::from_utf8(bytes).map_err(|e| format!("decrypted data is not valid UTF-8: {}", e))
    }

    /// Produce a stable, server-keyed digest for identity-bearing values that
    /// must participate in equality checks without being stored in plaintext.
    pub fn keyed_digest(&self, domain: &str, value: &str) -> String {
        let mut mac =
            HmacSha256::new_from_slice(&self.digest_key).expect("HMAC accepts a 32-byte key");
        mac.update(domain.as_bytes());
        mac.update(&[0]);
        mac.update(value.as_bytes());
        format!("{:x}", mac.finalize().into_bytes())
    }

    fn provider_session_scope_mac(
        &self,
        user_id: &str,
        session_id: &str,
        provider_id: &str,
        scope_id: &str,
    ) -> HmacSha256 {
        let mut mac =
            HmacSha256::new_from_slice(&self.digest_key).expect("HMAC accepts a 32-byte key");
        mac.update(b"astra.provider-session-scope.v1\0");
        for value in [user_id, session_id, provider_id, scope_id] {
            mac.update(&(value.len() as u64).to_be_bytes());
            mac.update(value.as_bytes());
        }
        mac
    }

    /// Sign the immutable provider scope of one session with the server key.
    pub fn sign_provider_session_scope(
        &self,
        user_id: &str,
        session_id: &str,
        provider_id: &str,
        scope_id: &str,
    ) -> String {
        URL_SAFE_NO_PAD.encode(
            self.provider_session_scope_mac(user_id, session_id, provider_id, scope_id)
                .finalize()
                .into_bytes(),
        )
    }

    /// Verify a scope proof without trusting its storage or its caller.
    pub fn verify_provider_session_scope(
        &self,
        user_id: &str,
        session_id: &str,
        provider_id: &str,
        scope_id: &str,
        proof: &str,
    ) -> bool {
        if proof.len() != 43 {
            return false;
        }
        let Ok(signature) = URL_SAFE_NO_PAD.decode(proof) else {
            return false;
        };
        self.provider_session_scope_mac(user_id, session_id, provider_id, scope_id)
            .verify_slice(&signature)
            .is_ok()
    }

    /// Verify a stored digest without exposing a secret-dependent prefix match.
    pub fn verify_keyed_digest(&self, domain: &str, value: &str, expected: &str) -> bool {
        if expected.len() != 64 {
            return false;
        }
        let mut bytes = [0_u8; 32];
        for (index, pair) in expected.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let Ok(pair) = std::str::from_utf8(pair) else {
                return false;
            };
            let Ok(value) = u8::from_str_radix(pair, 16) else {
                return false;
            };
            bytes[index] = value;
        }
        let mut mac =
            HmacSha256::new_from_slice(&self.digest_key).expect("HMAC accepts a 32-byte key");
        mac.update(domain.as_bytes());
        mac.update(&[0]);
        mac.update(value.as_bytes());
        mac.verify_slice(&bytes).is_ok()
    }
}

fn derive_fernet_key(secret_key: &str) -> String {
    URL_SAFE.encode(Sha256::digest(secret_key.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_encryptor(key: &str) -> FernetTokenEncryptor {
        FernetTokenEncryptor::new(key).expect("failed to create encryptor")
    }

    #[test]
    fn encrypt_decrypt_roundtrip() {
        let enc = make_encryptor("my-secret-key");
        let plaintext = "hello world";
        let ciphertext = enc.encrypt(plaintext).unwrap();
        assert_ne!(ciphertext, plaintext);
        assert_eq!(enc.decrypt(&ciphertext).unwrap(), plaintext);
    }

    #[test]
    fn decrypt_with_wrong_key_fails() {
        let enc1 = make_encryptor("key-one");
        let enc2 = make_encryptor("key-two");
        let ciphertext = enc1.encrypt("secret data").unwrap();
        let result = enc2.decrypt(&ciphertext);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("decryption failed"));
    }

    #[test]
    fn encrypt_decrypt_empty_plaintext() {
        let enc = make_encryptor("some-key");
        let ciphertext = enc.encrypt("").unwrap();
        assert_eq!(enc.decrypt(&ciphertext).unwrap(), "");
    }

    #[test]
    fn encrypt_decrypt_unicode_and_cjk() {
        let enc = make_encryptor("unicode-key");
        for text in &[
            "你好世界",
            "日本語テスト",
            "한국어",
            "émojis: 🚀🔥✅",
            "café résumé",
        ] {
            let ciphertext = enc.encrypt(text).unwrap();
            assert_eq!(enc.decrypt(&ciphertext).unwrap(), *text);
        }
    }

    #[test]
    fn keyed_digest_is_stable_domain_separated_and_keyed() {
        let first = make_encryptor("key-one");
        let same = make_encryptor("key-one");
        let other = make_encryptor("key-two");

        assert_eq!(
            first.keyed_digest("provider-header", "workspace-1"),
            same.keyed_digest("provider-header", "workspace-1")
        );
        assert_ne!(
            first.keyed_digest("provider-header", "workspace-1"),
            first.keyed_digest("provider-query", "workspace-1")
        );
        assert_ne!(
            first.keyed_digest("provider-header", "workspace-1"),
            other.keyed_digest("provider-header", "workspace-1")
        );
    }

    #[test]
    fn provider_session_scope_proof_binds_every_identity_component() {
        let key = make_encryptor("scope-key-one");
        let other_key = make_encryptor("scope-key-two");
        let proof = key.sign_provider_session_scope("user", "session", "provider", "workspace");
        assert!(key.verify_provider_session_scope(
            "user",
            "session",
            "provider",
            "workspace",
            &proof
        ));
        assert!(!key.verify_provider_session_scope("user", "session", "provider", "other", &proof));
        assert!(!key.verify_provider_session_scope(
            "user",
            "other",
            "provider",
            "workspace",
            &proof
        ));
        assert!(!key.verify_provider_session_scope(
            "other",
            "session",
            "provider",
            "workspace",
            &proof
        ));
        assert!(!key.verify_provider_session_scope(
            "user",
            "session",
            "other",
            "workspace",
            &proof
        ));
        assert!(!other_key.verify_provider_session_scope(
            "user",
            "session",
            "provider",
            "workspace",
            &proof
        ));
        assert!(!key.verify_provider_session_scope(
            "user",
            "session",
            "provider",
            "workspace",
            "invalid"
        ));
        assert!(!key.verify_provider_session_scope(
            "user",
            "session",
            "provider",
            "workspace",
            &"!".repeat(43)
        ));
        assert!(!key.verify_provider_session_scope(
            "user",
            "session",
            "provider",
            "workspace",
            &proof[..42]
        ));
        let mut altered = proof.clone().into_bytes();
        altered[0] = if altered[0] == b'A' { b'B' } else { b'A' };
        assert!(!key.verify_provider_session_scope(
            "user",
            "session",
            "provider",
            "workspace",
            std::str::from_utf8(&altered).unwrap()
        ));
        let ambiguous = key.sign_provider_session_scope("us", "ersession", "provider", "workspace");
        assert_ne!(proof, ambiguous);
    }

    #[test]
    fn keyed_digest_verification_requires_matching_domain_value_and_digest() {
        let key = make_encryptor("digest-verification-key");
        let digest = key.keyed_digest("domain-one", "value");
        assert!(key.verify_keyed_digest("domain-one", "value", &digest));
        assert!(!key.verify_keyed_digest("domain-two", "value", &digest));
        assert!(!key.verify_keyed_digest("domain-one", "different", &digest));
        assert!(!key.verify_keyed_digest("domain-one", "value", "not-a-digest"));
    }

    #[test]
    fn decrypt_invalid_ciphertext_fails() {
        let enc = make_encryptor("any-key");
        let result = enc.decrypt("not-a-valid-fernet-token");
        assert!(result.is_err());
    }

    #[test]
    fn sha256_hex_produces_correct_digest() {
        // Known SHA-256 of "hello"
        let digest = sha256_hex("hello");
        assert_eq!(
            digest,
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_eq!(digest.len(), 64);
    }

    #[test]
    fn derive_fernet_key_is_deterministic() {
        let key1 = derive_fernet_key("test-secret");
        let key2 = derive_fernet_key("test-secret");
        assert_eq!(key1, key2);
    }

    #[test]
    fn derive_fernet_key_differs_for_different_inputs() {
        assert_ne!(derive_fernet_key("key-a"), derive_fernet_key("key-b"));
    }

    // -- from_key --

    #[test]
    fn from_key_some_uses_provided_key() {
        let enc = FernetTokenEncryptor::from_key(Some("my-explicit-key")).unwrap();
        let expected = FernetTokenEncryptor::new("my-explicit-key").unwrap();
        let ct = enc.encrypt("hello").unwrap();
        assert_eq!(expected.decrypt(&ct).unwrap(), "hello");
    }

    #[test]
    #[serial_test::serial]
    fn from_key_some_ignores_env_var() {
        // Even if ASTRA_TOKEN_ENCRYPTION_KEY is absent, Some(key) must succeed.
        let prev = std::env::var("ASTRA_TOKEN_ENCRYPTION_KEY").ok();
        unsafe { std::env::remove_var("ASTRA_TOKEN_ENCRYPTION_KEY") };
        let result = FernetTokenEncryptor::from_key(Some("standalone-key"));
        // restore
        if let Some(v) = prev {
            unsafe { std::env::set_var("ASTRA_TOKEN_ENCRYPTION_KEY", v) };
        }
        assert!(result.is_ok(), "from_key(Some) must not need env var");
    }

    #[test]
    #[serial_test::serial]
    fn from_key_none_falls_back_to_env() {
        let prev = std::env::var("ASTRA_TOKEN_ENCRYPTION_KEY").ok();
        unsafe { std::env::set_var("ASTRA_TOKEN_ENCRYPTION_KEY", "env-key") };
        let enc = FernetTokenEncryptor::from_key(None);
        // restore
        match prev {
            Some(v) => unsafe { std::env::set_var("ASTRA_TOKEN_ENCRYPTION_KEY", v) },
            None => unsafe { std::env::remove_var("ASTRA_TOKEN_ENCRYPTION_KEY") },
        }
        let enc = enc.unwrap();
        let expected = FernetTokenEncryptor::new("env-key").unwrap();
        let ct = enc.encrypt("world").unwrap();
        assert_eq!(expected.decrypt(&ct).unwrap(), "world");
    }

    #[test]
    #[serial_test::serial]
    fn from_key_none_without_env_fails() {
        let prev = std::env::var("ASTRA_TOKEN_ENCRYPTION_KEY").ok();
        unsafe { std::env::remove_var("ASTRA_TOKEN_ENCRYPTION_KEY") };
        let result = FernetTokenEncryptor::from_key(None);
        // restore
        if let Some(v) = prev {
            unsafe { std::env::set_var("ASTRA_TOKEN_ENCRYPTION_KEY", v) };
        }
        assert!(result.is_err());
    }

    #[test]
    fn same_plaintext_produces_different_ciphertexts() {
        let enc = make_encryptor("nonce-key");
        let c1 = enc.encrypt("same").unwrap();
        let c2 = enc.encrypt("same").unwrap();
        // Fernet includes a random IV, so ciphertexts should differ
        assert_ne!(c1, c2);
        assert_eq!(enc.decrypt(&c1).unwrap(), "same");
        assert_eq!(enc.decrypt(&c2).unwrap(), "same");
    }

    #[test]
    fn non_utf8_decrypt_fails() {
        // Manually encrypt raw non-UTF-8 bytes via the underlying fernet,
        // then verify our decrypt wrapper rejects them.
        let derived = derive_fernet_key("raw-key");
        let fernet = Fernet::new(&derived).unwrap();
        let non_utf8: &[u8] = &[0xFF, 0xFE, 0x80];
        let ciphertext = fernet.encrypt(non_utf8);
        let enc = make_encryptor("raw-key");
        let result = enc.decrypt(&ciphertext);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("not valid UTF-8"));
    }
}
#[test]
fn memory_scope_proof_rejects_legacy_scope_signatures_and_identity_substitution() {
    let key = FernetTokenEncryptor::new("memory-scope-test-key").unwrap();
    let proof = key.sign_provider_memory_scope("user", "session", "moi", "workspace");
    assert!(key.verify_provider_memory_scope("user", "session", "moi", "workspace", &proof));
    for (user, session, provider, workspace) in [
        ("other", "session", "moi", "workspace"),
        ("user", "other", "moi", "workspace"),
        ("user", "session", "other", "workspace"),
        ("user", "session", "moi", "other"),
    ] {
        assert!(!key.verify_provider_memory_scope(user, session, provider, workspace, &proof));
    }
    let legacy = key.sign_provider_session_scope("user", "session", "moi", "workspace");
    assert!(!key.verify_provider_memory_scope("user", "session", "moi", "workspace", &legacy));
    assert!(!key.verify_provider_session_scope("user", "session", "moi", "workspace", &proof));
    assert!(
        !FernetTokenEncryptor::new("other-key")
            .unwrap()
            .verify_provider_memory_scope("user", "session", "moi", "workspace", &proof)
    );
}
