//! Generated log lines of the services behind a web shop.

use super::{pick, Fields};
use crate::dummy::Rng;

/// The machines the services run on.
const HOSTS: [&str; 12] = [
    "node01", "node02", "node03", "node04", "node05", "node06", "node07", "node08", "node09",
    "node10", "node11", "node12",
];
const USERS: [&str; 12] = [
    "amelia", "bruno", "chen", "dalia", "emeka", "fatima", "goran", "hana", "ivan", "julia",
    "kofi", "lucia",
];
const PLACES: [&str; 8] = [
    "Berlin", "Lagos", "Madrid", "Mumbai", "Osaka", "Paris", "Toronto", "Warsaw",
];

/// First second of `time` (2026-11-01 UTC).
const TIME_FROM: u64 = 1_793_491_200;
/// Width of the `time` range: 30 days.
const TIME_SPAN: u64 = 30 * 86_400;

/// A kind of line: its service, its HTTP status and its text. `{user}`, `{place}`, `{order}`,
/// `{count}` and `{ms}` (the duration of the line) are filled in.
type Line = (&'static str, u64, &'static str);

const DEBUG: [Line; 6] = [
    ("catalog", 200, "Cache hit for product {count}"),
    (
        "catalog",
        304,
        "Product {count} is unchanged, sending no body",
    ),
    (
        "search",
        200,
        "Query plan uses the price index and reads {count} entries",
    ),
    ("gateway", 200, "Health check answered in {ms} ms"),
    (
        "accounts",
        200,
        "Session of user {user} is valid for {count} more minutes",
    ),
    (
        "payments",
        200,
        "Exchange rates refreshed from the central bank",
    ),
];
const INFO: [Line; 14] = [
    ("accounts", 200, "User {user} signed in from {place}"),
    ("accounts", 200, "User {user} signed out"),
    ("accounts", 201, "New account created for {user}"),
    (
        "accounts",
        200,
        "Password changed for user {user} after email confirmation",
    ),
    ("checkout", 201, "Order {order} placed by {user}"),
    (
        "checkout",
        200,
        "Discount code applied to the basket of {user}",
    ),
    ("payments", 200, "Card payment for order {order} accepted"),
    ("payments", 200, "Refund for order {order} sent to the bank"),
    (
        "shipping",
        200,
        "Order {order} left the warehouse in {place}",
    ),
    ("shipping", 200, "Parcel for {user} delivered in {place}"),
    (
        "search",
        200,
        "Search for winter shoes returned {count} results",
    ),
    (
        "catalog",
        200,
        "Imported {count} products from the supplier",
    ),
    (
        "mailer",
        202,
        "Order confirmation for {order} queued for sending",
    ),
    (
        "mailer",
        200,
        "Weekly newsletter sent to {count} subscribers",
    ),
];
const WARN: [Line; 9] = [
    ("accounts", 401, "Wrong password for user {user}"),
    (
        "accounts",
        429,
        "Too many login attempts from {place}, slowing down",
    ),
    ("gateway", 200, "Slow request: the response took {ms} ms"),
    ("gateway", 404, "No page at this address, asked by {user}"),
    (
        "checkout",
        409,
        "Item sold out while {user} was paying for order {order}",
    ),
    (
        "payments",
        402,
        "Card declined for order {order}, asking for another one",
    ),
    (
        "shipping",
        200,
        "Delivery of order {order} delayed by bad weather in {place}",
    ),
    (
        "catalog",
        200,
        "Stock is low: only {count} pieces left in {place}",
    ),
    (
        "mailer",
        200,
        "Mail server busy, trying again in {count} seconds",
    ),
];
const ERROR: [Line; 9] = [
    (
        "payments",
        504,
        "Payment provider timed out after {ms} ms for order {order}",
    ),
    (
        "payments",
        502,
        "Connection refused by the payment provider",
    ),
    (
        "checkout",
        500,
        "Could not save order {order}: database connection lost",
    ),
    (
        "search",
        503,
        "Search is unavailable: the index is still loading",
    ),
    (
        "gateway",
        502,
        "Upstream service closed the connection without an answer",
    ),
    ("gateway", 504, "Request timed out after {ms} ms"),
    (
        "catalog",
        500,
        "Import failed: line {count} of the supplier file is broken",
    ),
    (
        "mailer",
        500,
        "Could not send the invoice for order {order}: mailbox full",
    ),
    (
        "shipping",
        500,
        "Label printer in {place} does not respond, disk full",
    ),
];

/// Line `n`: `duration` is in milliseconds, `time` in Unix seconds.
pub(super) fn document(seed: u64, n: u64) -> Fields {
    let mut rng = Rng::derived(seed, n, 0);
    // Out of 100 lines: 15 debug, 65 info, 13 warn and 7 error; the worse, the slower.
    let (level, lines, slowest): (_, &[Line], _) = match rng.below(100) {
        0..15 => ("debug", &DEBUG, 40),
        15..80 => ("info", &INFO, 400),
        80..93 => ("warn", &WARN, 4_000),
        _ => ("error", &ERROR, 30_000),
    };
    let (service, status, text) = pick(&mut rng, lines);
    let duration = slowest / 10 + rng.below(slowest * 9 / 10);
    let message = text
        .replace("{user}", pick(&mut rng, &USERS))
        .replace("{place}", pick(&mut rng, &PLACES))
        .replace("{order}", &(10_000 + rng.below(90_000)).to_string())
        .replace("{count}", &(2 + rng.below(58)).to_string())
        .replace("{ms}", &duration.to_string());
    vec![
        ("message", message),
        ("service", service.to_owned()),
        ("level", level.to_owned()),
        ("host", pick(&mut rng, &HOSTS).to_owned()),
        ("status", status.to_string()),
        ("duration", duration.to_string()),
        ("time", (TIME_FROM + rng.below(TIME_SPAN)).to_string()),
    ]
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn lines_are_filled_in_and_cover_every_service_and_level() {
        let (mut services, mut levels) = (BTreeSet::new(), BTreeSet::new());
        for n in 0..1_000 {
            let line = document(1, n);
            assert!(!line[0].1.contains(['{', '}']), "{line:?}");
            services.insert(line[1].1.clone());
            levels.insert(line[2].1.clone());
        }
        assert_eq!(services.len(), 8);
        assert_eq!(levels.len(), 4);
    }
}
