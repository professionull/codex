use super::*;

#[test]
fn proactive_stdio_budget_refusal_is_resource_exhaustion() {
    let error = anyhow::Error::new(resource_exhausted_io_error(
        "local MCP stdio process budget exhausted",
    ))
    .context("failed to launch local MCP server");

    assert!(is_resource_exhaustion_error(&error));
}

#[cfg(unix)]
#[test]
fn wrapped_os_descriptor_exhaustion_is_resource_exhaustion() {
    for raw_os_error in [libc::EMFILE, libc::ENFILE] {
        let error = anyhow::Error::new(std::io::Error::other(std::io::Error::from_raw_os_error(
            raw_os_error,
        )))
        .context("failed to launch local MCP server");

        assert!(is_resource_exhaustion_error(&error));
    }
}

#[test]
fn unrelated_startup_error_is_not_resource_exhaustion() {
    let error = anyhow::anyhow!("MCP initialize request failed");

    assert!(!is_resource_exhaustion_error(&error));
}
