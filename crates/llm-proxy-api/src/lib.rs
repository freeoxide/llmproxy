//! Read-only, admin-authenticated `/usage` query surface over the proxy's
//! usage ledger: every route is a `GET` behind `Authorization: Bearer
//! <admin-token>` and no response carries request bodies. With a cooldown
//! store attached it also serves `/usage/cooldowns`: what the store is
//! resting, why, and until when.

#![deny(missing_docs)]

mod auth;
mod routes;

pub use routes::UsageApi;
