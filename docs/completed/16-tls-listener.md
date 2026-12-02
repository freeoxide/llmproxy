# 16. Listener TLS

- **Status:** Completed (2026-11-29)
- **Depends on:** 09
- **Audit rows:** None
- **Code-audit bugs:** None
- **Backlog:** None
- **Conflicts:** None

Serve the daemon's sockets over TLS, behind the daemon's `tls` cargo feature. The default
build binds plain TCP as before and gains no dependency.

## To do

1. **`[server.tls]`.** One certificate chain and one key for every socket the daemon binds.
2. **The listener.** A rustls listener on the main, admin and MCP sockets, and a startup
   error when the section is set in a build without the feature.

## Done

Tests are in `apps/llm-proxy/src/tls.rs`, `apps/llm-proxy/tests/cli_serve.rs`,
`apps/llm-proxy/src/state.rs` and `apps/llm-proxy/src/reload.rs`.

- `[server.tls]` has `cert` and `key`, two PEM files; the chain lists its leaf first and the
  paths are used as given. It is off by default: without it every socket is plain TCP.
- With the feature, every socket the daemon binds answers TLS 1.2 and 1.3 with that
  certificate: the main listener, the dedicated admin listener and the MCP gateway, which
  are all bound by one function. A client that trusts the certificate is served and one
  that trusts nothing fails the handshake. A plaintext request on the same port is
  refused, never answered (`health_answers_a_client_trusting_the_certificate_and_no_other`,
  `a_plaintext_request_on_the_tls_listener_gets_no_http_answer`), and the admin listener
  asks for its token over TLS
  (`the_dedicated_admin_listener_answers_usage_over_tls_behind_the_token`). The startup
  line `llm-proxy listening` carries `tls=true`.
- The router still sees each connection's TCP peer address, so client-IP limits and the
  host guard read the same address as on plain TCP
  (`a_stalled_handshake_does_not_hold_up_the_next_connection`).
- A certificate that cannot be read, a chain without one and a key that does not match
  the leaf each stop startup naming the file, and the key's bytes never reach the error
  (`a_certificate_file_that_cannot_be_read_is_refused_naming_its_path`,
  `a_chain_without_a_certificate_is_refused`,
  `a_key_that_does_not_match_the_certificate_is_refused_naming_both_files`). The check
  runs before any socket is bound and before the PID file is claimed
  (`a_tls_section_the_daemon_cannot_serve_stops_startup_naming_the_cause`).
- Without the feature, `[server.tls]` stops startup naming the section and the feature.
  The sockets are never served in plain TCP instead
  (`server_tls_loads_with_the_feature_and_refuses_without_it`, and the binary test above).
- Each handshake runs on its own task under a ten-second bound. A connection that never
  handshakes delays no other and is closed at the bound; a failed one is logged at debug
  with the peer address, and the listener goes on either way
  (`a_stalled_handshake_does_not_hold_up_the_next_connection`,
  `a_stalled_handshake_is_closed_at_the_bound_and_the_listener_goes_on`,
  `a_failed_handshake_costs_the_next_connection_nothing`).
- The certificate is read once, at startup. A reload that edits the section is refused
  naming `server.tls` (`a_tls_section_edit_is_refused_as_restart_required`).
- `llm-proxy validate` lists both files, `disabled` when the section is unset
  (`every_documented_setting_has_a_row_with_its_resolved_value`,
  `unset_new_settings_still_have_rows_attributed_to_defaults` in
  `apps/llm-proxy/src/provenance.rs`).
- Dependencies. `tokio-rustls` 0.26 is optional behind the feature, with its default
  features off so that `ring` stays the only crypto provider; it was already in
  `Cargo.lock` through `reqwest`, so the lock gains no package for it. `rcgen` 0.13 is a
  test-only dependency that writes the certificates the tests run on; 0.14 needs Rust 1.88,
  above the workspace's 1.85. It brings `pem` and `yasna` into the lock, on the test edge
  of `apps/llm-proxy` alone.

## Not built

- A check of the key file's permissions.
- Certificate reload: a change needs a restart.
- Client certificates.
- ACME. Certificates come from other tools, by their paths.
- HTTP/2 over TLS: no ALPN is negotiated.
- A configurable handshake bound, or a limit on handshakes in flight.
- Plain HTTP for connections from the same computer. With the section set, the port
  answers TLS to everyone.
- TLS per listener. One section covers every socket.
- A test on the MCP gateway's socket. It binds through the same function as the other
  two and is exercised only that way.

## Done when

- A build without the feature serves as before and has no new dependency.
- With the feature and `[server.tls]`, every socket of the daemon answers TLS and no
  plaintext request is answered.
- Set without the feature, the section stops startup.
- The tests named above pass.
