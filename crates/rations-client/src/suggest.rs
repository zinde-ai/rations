//! Suggestions: `suggest_add`, `suggest_get`, `suggest_delete` and `suggest_len`.

use rations_proto::pb;

use crate::client::{Client, Kind};
use crate::error::Result;

/// What `suggest_get` asks for besides the prefix.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SuggestOptions {
    /// Also strings within one edit of the prefix.
    pub fuzzy: bool,
    /// The scores come back with the strings.
    pub with_scores: bool,
    /// Drops the strings that score far below the best.
    pub trim: bool,
    /// The payloads come back with the strings.
    pub with_payloads: bool,
    /// At most this many strings (five without it).
    pub max: Option<usize>,
}

/// A string a dictionary suggests.
#[derive(Clone, Debug, PartialEq)]
pub struct Suggestion {
    /// The string.
    pub text: String,
    /// Its score, if the call asked for it.
    pub score: Option<f64>,
    /// Its payload, if the call asked for it and the string has one.
    pub payload: Option<Vec<u8>>,
}

/// Setting a score twice gives the same score; adding to it twice does not.
pub(crate) fn suggest_add_kind(incr: bool) -> Kind {
    if incr {
        Kind::Once
    } else {
        Kind::Idempotent
    }
}

impl Client {
    /// Adds a string to the dictionary (or changes it) and returns the dictionary's size. With
    /// `incr` the score is added to the string's old one, and the call is not tried again after
    /// the request was sent: a lost reply would add the score twice. Without `incr` it is tried again
    /// after `UNAVAILABLE`, like `hash_set`.
    pub async fn suggest_add(
        &self,
        dict: &str,
        text: &str,
        score: f64,
        incr: bool,
        payload: Option<&[u8]>,
    ) -> Result<usize> {
        let message = pb::SuggestAddRequest {
            dict: dict.to_owned(),
            text: text.to_owned(),
            score,
            incr,
            payload: payload.map(<[u8]>::to_vec),
        };
        self.call(suggest_add_kind(incr), |mut c| {
            let request = message.clone();
            async move { c.suggest_add(request).await }
        })
        .await
        .map(|r| r.size as usize)
    }

    /// The strings that start with `prefix` (or are one edit from it
    /// with `fuzzy`), best first. The prefix takes at least 2 bytes and at most 100 characters.
    pub async fn suggest_get(
        &self,
        dict: &str,
        prefix: &str,
        options: &SuggestOptions,
    ) -> Result<Vec<Suggestion>> {
        let message = pb::SuggestGetRequest {
            dict: dict.to_owned(),
            prefix: prefix.to_owned(),
            fuzzy: options.fuzzy,
            max: options.max.map(|m| u32::try_from(m).unwrap_or(u32::MAX)),
            with_scores: options.with_scores,
            with_payloads: options.with_payloads,
            trim: options.trim,
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.suggest_get(request).await }
        })
        .await
        .map(|r| {
            r.suggestions
                .into_iter()
                .map(|s| Suggestion {
                    text: s.text,
                    score: s.score,
                    payload: s.payload,
                })
                .collect()
        })
    }

    /// Removes a string; whether it was there.
    pub async fn suggest_delete(&self, dict: &str, text: &str) -> Result<bool> {
        let message = pb::SuggestDeleteRequest {
            dict: dict.to_owned(),
            text: text.to_owned(),
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.suggest_delete(request).await }
        })
        .await
        .map(|r| r.deleted)
    }

    /// How many strings the dictionary holds.
    pub async fn suggest_len(&self, dict: &str) -> Result<usize> {
        let message = pb::SuggestLenRequest {
            dict: dict.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.suggest_len(request).await }
        })
        .await
        .map(|r| r.len as usize)
    }
}
