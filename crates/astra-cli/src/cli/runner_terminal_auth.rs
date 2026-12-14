use astra_services::auth::MOI_RUNNER_TERMINAL_PREFIX as TOKEN_PREFIX;
use std::io::Read;
use std::sync::OnceLock;

static STARTUP: OnceLock<RunnerTerminalAuth> = OnceLock::new();

pub(crate) fn active() -> Option<&'static RunnerTerminalAuth> {
    STARTUP.get()
}

const STARTUP_FILE_ENV: &str = "OPENSHELL_TERMINAL_STARTUP_FILE";

pub(crate) fn is_terminal_token(token: &str) -> bool {
    token.starts_with(TOKEN_PREFIX)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunnerTerminalAuth {
    #[serde(rename = "type")]
    kind: String,
    pub(crate) api_url: String,
    pub(crate) access_token: String,
}

impl RunnerTerminalAuth {
    pub(crate) fn matches_endpoint(&self, api: &astra_thin_client::ThinClient) -> bool {
        api.base_url().as_str().trim_end_matches('/') == self.api_url
    }

    pub(crate) fn profile_name(&self) -> String {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(self.api_url.as_bytes());
        hash.update([0]);
        hash.update(self.access_token.as_bytes());
        format!("runner-terminal-{:x}", hash.finalize())
    }
}

/// Read the supervisor's startup file once. A running CLI must keep its
/// original endpoint, credential and local history owner together.
pub(crate) fn bind_process(flag: Option<&str>) -> Result<Option<String>, String> {
    let Some(path) = std::env::var_os(STARTUP_FILE_ENV) else {
        return Ok(None);
    };
    let file = std::fs::File::open(path).map_err(|_| "Cannot open Runner terminal startup file")?;
    let metadata = file
        .metadata()
        .map_err(|_| "Cannot inspect Runner terminal startup file")?;
    if !metadata.is_file() || metadata.len() > 4096 {
        return Err("Invalid Runner terminal startup file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err("Runner terminal startup file must be private".into());
        }
    }
    let mut body = Vec::new();
    file.take(4097)
        .read_to_end(&mut body)
        .map_err(|_| "Cannot read Runner terminal startup file")?;
    if body.len() > 4096 {
        return Err("Invalid Runner terminal startup file".into());
    }
    let binding = parse_binding(&body)?;
    if let Some(flag) = flag
        && normalize_endpoint(flag)? != binding.api_url
    {
        return Err("Runner terminal authentication is bound to its Astra endpoint".into());
    }
    let endpoint = binding.api_url.clone();
    STARTUP
        .set(binding)
        .map_err(|_| "Runner terminal is already bound")?;
    Ok(Some(endpoint))
}

fn parse_binding(body: &[u8]) -> Result<RunnerTerminalAuth, String> {
    let mut binding: RunnerTerminalAuth =
        serde_json::from_slice(body).map_err(|_| "Invalid Runner terminal startup data")?;
    if binding.kind != "moi_runner_astra_v1"
        || !binding
            .access_token
            .strip_prefix(TOKEN_PREFIX)
            .is_some_and(|value| !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic()))
    {
        return Err("Invalid Runner terminal startup data".into());
    }
    binding.api_url = normalize_endpoint(&binding.api_url)?;
    Ok(binding)
}

fn normalize_endpoint(endpoint: &str) -> Result<String, String> {
    let url = reqwest::Url::parse(endpoint).map_err(|_| "Invalid Runner Astra endpoint")?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.host_str().is_none()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("Invalid Runner Astra endpoint".into());
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

#[cfg(test)]
mod tests {
    use super::parse_binding;

    #[test]
    fn runner_terminal_endpoint_requires_an_origin() {
        assert_eq!(
            super::normalize_endpoint("https://astra.example.test:8443/").unwrap(),
            "https://astra.example.test:8443"
        );
        assert!(super::normalize_endpoint("https://astra.example.test/astra/").is_err());
    }

    #[test]
    fn runner_terminal_binding_requires_expected_purpose_and_endpoint() {
        let startup = br#"{"type":"moi_runner_astra_v1","api_url":"https://astra.example.test/","access_token":"moi-runner-terminal-v1.synthetic"}"#;
        let binding = parse_binding(startup).unwrap();
        assert_eq!(binding.api_url, "https://astra.example.test");
        let mut other = parse_binding(startup).unwrap();
        assert_eq!(binding.profile_name(), other.profile_name());
        other.access_token.push('2');
        assert_ne!(binding.profile_name(), other.profile_name());
        let empty = br#"{"type":"moi_runner_astra_v1","api_url":"https://astra.example.test","access_token":"moi-runner-terminal-v1."}"#;
        assert!(parse_binding(empty).is_err());
        let edge = br#"{"type":"moi_runner_astra_v1","api_url":"https://astra.example.test","access_token":"moi-user-token-v1.synthetic"}"#;
        assert!(parse_binding(edge).is_err());
        let foreign = br#"{"type":"moi_runner_astra_v1","api_url":"file:///etc/hosts","access_token":"moi-runner-terminal-v1.synthetic"}"#;
        assert!(parse_binding(foreign).is_err());
    }
}
