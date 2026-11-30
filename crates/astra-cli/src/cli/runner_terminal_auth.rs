use std::io::Read;

const STARTUP_FILE_ENV: &str = "OPENSHELL_TERMINAL_STARTUP_FILE";
pub(crate) const TOKEN_PREFIX: &str = "moi-runner-terminal-v1.";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunnerTerminalAuth {
    #[serde(rename = "type")]
    kind: String,
    pub(crate) api_url: String,
    pub(crate) access_token: String,
}

pub(crate) fn load_binding() -> Result<Option<RunnerTerminalAuth>, String> {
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
    parse_binding(&body).map(Some)
}

fn parse_binding(body: &[u8]) -> Result<RunnerTerminalAuth, String> {
    let mut binding: RunnerTerminalAuth =
        serde_json::from_slice(body).map_err(|_| "Invalid Runner terminal startup data")?;
    if binding.kind != "moi_runner_astra_v1" || !binding.access_token.starts_with(TOKEN_PREFIX) {
        return Err("Invalid Runner terminal startup data".into());
    }
    let url = reqwest::Url::parse(&binding.api_url).map_err(|_| "Invalid Runner Astra endpoint")?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.host_str().is_none()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("Invalid Runner Astra endpoint".into());
    }
    binding.api_url = format!("{}/", url.as_str().trim_end_matches('/'));
    Ok(binding)
}

#[cfg(test)]
mod tests {
    use super::parse_binding;

    #[test]
    fn runner_terminal_binding_requires_expected_purpose_and_endpoint() {
        let startup = br#"{"type":"moi_runner_astra_v1","api_url":"https://astra.example.test/","access_token":"moi-runner-terminal-v1.synthetic"}"#;
        assert_eq!(
            parse_binding(startup).unwrap().api_url,
            "https://astra.example.test/"
        );
        let edge = br#"{"type":"moi_runner_astra_v1","api_url":"https://astra.example.test","access_token":"moi-user-token-v1.synthetic"}"#;
        assert!(parse_binding(edge).is_err());
        let foreign = br#"{"type":"moi_runner_astra_v1","api_url":"file:///etc/hosts","access_token":"moi-runner-terminal-v1.synthetic"}"#;
        assert!(parse_binding(foreign).is_err());
    }
}
