pub fn local_observer_config() -> (String, String) {
    assert_eq!(
        std::env::var("ASTRA_TEST_MEMORIA_OBSERVER_LIVE").as_deref(),
        Ok("1")
    );
    let base = std::env::var("ASTRA_TEST_MEMORIA_OBSERVER_URL").expect("local test URL");
    let url = reqwest::Url::parse(&base).expect("valid test URL");
    assert_eq!(
        url.scheme(),
        "http",
        "this smoke is for a dedicated local backend"
    );
    assert!(
        url.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        }),
        "remote backends are forbidden"
    );
    assert!(url.username().is_empty() && url.password().is_none());
    assert!(url.query().is_none() && url.fragment().is_none() && url.path() == "/");
    let key = std::env::var("ASTRA_TEST_MEMORIA_OBSERVER_KEY").expect("local test credential");
    assert!(!key.is_empty());
    (base.trim_end_matches('/').to_owned(), key)
}
