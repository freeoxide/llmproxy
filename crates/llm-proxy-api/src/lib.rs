//! Admin-authenticated `/usage` surface over the proxy's usage ledger, with
//! every route behind `Authorization: Bearer <admin-token>` and no response
//! carrying request bodies. The queries are `GET`s. The one route that
//! writes is `POST /usage/requests`: usage an app reports for calls it made
//! straight to a vendor, which takes identifiers, token counts and costs
//! and refuses everything else. Only [`UsageApi::router_with_ingest`]
//! serves it; [`UsageApi::read_only_router`] leaves it out. With a cooldown
//! store attached it also
//! serves `/usage/cooldowns`: what the store is resting, why, and until when.

#![deny(missing_docs)]

mod auth;
mod routes;

pub use routes::{
    RequestsWindow, UsageApi, ingest_usage_request, parse_requests_window, parse_source_filter,
};
