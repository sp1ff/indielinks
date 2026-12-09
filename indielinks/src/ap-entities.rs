// Copyright (C) 2025-2026 Michael Herstine <sp1ff@pobox.com>
//
// This file is part of indielinks.
//
// indielinks is free software: you can redistribute it and/or modify it under the terms of the GNU
// General Public License as published by the Free Software Foundation, either version 3 of the
// License, or (at your option) any later version.
//
// indielinks is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without
// even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
// General Public License for more details.
//
// You should have received a copy of the GNU General Public License along with indielinks.  If not,
// see <http://www.gnu.org/licenses/>.

//! # ActivityPub Entities
//!
//! ## Introduction
//!
//! [ActivityPub] [defines] a number of entities as part of the protocol, represented as [JSON-LD]
//! documents. I suppose it's to the authors' credit that they realized that JSON itself is far too
//! flexible (shall an optional attribute be simply not present? present with a null value? What
//! does the "name" field denote, precisely?), and [JSON-LD] seems better than XML namespaces, but
//! still; I would have preferred [JSON Schema].
//!
//! [ActivityPub]: https://www.w3.org/TR/activitypub/
//! [defines]: https://www.w3.org/TR/activitystreams-vocabulary
//! [JSON-LD]: https://www.w3.org/TR/json-ld/#the-context
//! [JSON Schema]: https://json-schema.org/
//!
//! ActivityPub applications such as indielinks need to both serialize internal representations of
//! entities to compliant JSON-LD representations and deserialize JSON-LD documents to internal
//! representations thereof. In some cases, the author will be in posession of a JSON-LD document
//! that could represent any of a number of acceptable entities (e.g. a user inbox can receive
//! likes, follows & boosts, among other things), so the deserialization process will have to work
//! without a priori knowledge of the type being deserialized (though it will have at least a
//! constrained set of possibilities).
//!
//! Finally, ActivityPub is [famously] [poorly] [specified], leading to a wide range of
//! implementations in the wild (though I have my suspicions as to how compliant some of those
//! implementations are), and the reality that in order to federate with other ActivityPub
//! applications, you need "tune" your implementation to theirs.
//!
//! [famously]: https://gopiandcode.uk/logs/log-writing-activitypub.html#org6cb5e5d
//! [poorly]: https://rknight.me/blog/building-an-activitypub-server/
//! [specified]: https://raphaelluckom.com/posts/Things%20I%27ve%20learned%20about%20ActivityPub%20so%20far.html
//!
//! [Kiran Gopinathan] looked to what others had done, and found that [Pleroma] had an entire
//! [folder] filled with JSON-LD documents their developers had encountered in the wild, something I
//! intend to emulate.
//!
//! [Kiran Gopinathan]: https://gopiandcode.uk/logs/log-writing-activitypub.html
//! [Pleroma]: https://git.pleroma.social/pleroma
//! [folder]: https://git.pleroma.social/pleroma/pleroma/-/blob/develop/test/fixtures/peertube/actor-person.json
//!
//! ## activitypub-federation
//!
//! There is a popular crate, [activitypub-federation], that provides a number of services for
//! authors of ActivityPub applications, including serde to & from JSON-LD representation of
//! entities. I'm not using it because I'm not sure I care for their API, in particular their
//! handling of the situation noted above of being in posession of a JSON-LD document that could
//! represent any of a given set of entities and needing to deserialize it to the correct type:
//! their crate "works by attempting to parse the received JSON data with each variant in order. The
//! first variant which parses without errors is used for receiving. This means you should avoid
//! defining multiple activities in a way that they might conflict and parse the same data." This
//! seems unappealing to me, especially in the presence of a vocabulary in which each type contains
//! a "type" field that *tells you the type of thing you're reading*.
//!
//! [activitypub-federation]: https://docs.rs/activitypub_federation/latest/activitypub_federation
//!
//! It's possible that this is all a result of my tendency to eschew libraries & simply "code it up"
//! myself; we'll see.
//!
//! ## Design
//!
//! I see two approaches, here:
//!
//! 1) This first, which I'll term the "strict" approach, would be to take the JSON-LD document,
//!    expand (fetching the schemas as needed) and validate it, convert it to either a
//!    `serde_json::Value` or a `json_syntax::Value`, and then call `from_value()` for a sum type.
//!    This has the benefit of validating the JSON-LD and handling the full JSON-LD syntax (e.g.
//!    "toot" resolving to "<http://joinmastodon.org/ns#>") at the cost of fetching schema documents
//!    (which may or may not be available at runtime), the conversion step, requiring JSON-LD
//!    compliance from all our peers, and the general hassle of the `json-ld` crate which is poorly
//!    documented & requires a number of subsidiary crates in order to do anything interesting, but
//!    doesn't publicly export them.
//!
//!    I suppose I could mitigate the problem of having to download schema documents by grabbing the
//!    commonly-used ones & packaging them with indielinks.
//!
//! 2) The second, which I'll call the "loose" approach; treat the JSON-LD document as plain JSON &
//!    deserialize a sum type from that. This has the benefit of being insensitive to JSON-LD
//!    non-compliance, not requiring the availability of schema documents at runtime, and doing
//!    serde directly against the input data. It has the cost of expecting all our peers to use the
//!    same terms in their JSON-LD documents (e.g. if Mastodon decides to write a Follow with a
//!    field of "actor", and Lemmy decides to write the same information with a name of "user"
//!    [mapping "user" to the same entity in the context] then we'll break with no recourse)
//!
//! My inclination is to gamble on 2) until we hit a snag we can't work around, on the suspicion
//! that few ActivityPub developers have bothered with JSON-LD; from my reading, they just treat it
//! as JSON. So the scheme would be:
//!
//! 1) define a struct for each ActivityPub entity, designed to serialize & deserialize to & from
//!    the JSON-LD we expect to exchange with our peers. Note that the structs directly representing
//!    ActivityPub entities (`Note`, `Create` and so forth) don't include a "type" field; we'll add
//!    that when converting instances to JSON-LD, and ignore it when directly deserializing a
//!    JSON-LD document to that type. It would be an odd fit in any event (a member varialbe
//!    whose value is fixed), and if present would conflict with it's use in step 2):
//!
//! 2) define an enum with a variant for each entity, using internal tagging for serde; when
//!    deserializing from a JSON-LD document, this will use the `type` field to pick-out the correct
//!    variant, and when we serialize instances of these enumerations, it will be as part of an
//!    "inner" entity; a field of an enclosing entity. There, we presumably *want* the `type` field
//!    written out. I don't see us ever serializing instances of these enumerations directly to a
//!    JSON-LD document.
//!
//! 3) to serialize, equip each entity with a `new()` method taking as parameters the internal types
//!    needed to build-up the ActivityPub representation
//!
//! I'll validate against the Pleroma test JSON-LD document suite. My _hope_ is that this is as
//! compliant as possible, while still maintaining the possibility of "fine-tuning" serde so as to
//! maintain compatibility with as many other apps as possible.

use std::{collections::HashMap, fmt::Display, result::Result as StdResult};

use axum::Json;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use either::Either;
use http::{Method, Request, StatusCode};
use lazy_static::lazy_static;
use nonempty_collections::NEVec;
use picky::key::PublicKey as PickyPublicKey;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use snafu::{Backtrace, OptionExt, ResultExt, Snafu};
use tap::Pipe;
use tower::ServiceExt;
use tracing::{error, info};
use url::Url;
use uuid::Uuid;

use indielinks_shared::{
    api::FeedPost,
    entities::{Post, PostId, UserPrivateKey, Username},
    known_good,
    nonempty_string::NonEmptyString,
    origin::Origin,
};

use indielinks_shared::acct::Account;

use crate::{
    entities::{
        FollowId, InReply, IncomingReply, LikeId, OutgoingReply, OutgoingShare, ReplyId, ShareId,
        User, Visibility,
    },
    sanitized_html::{parse, ParseResult, SanitizedHtml},
};

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       module Error type                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to deserialize an Actor: {source}"))]
    ActorDe {
        body: bytes::Bytes,
        source: serde_json::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Unexpected object `id` type"))]
    BadObjectId { backtrace: Backtrace },
    #[snafu(display("Failed to set request body: {source}"))]
    Body {
        source: http::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("{url} cannot be a base, which is not permitted"))]
    CannotBeABase { url: Box<Url>, backtrace: Backtrace },
    #[snafu(display("More than one capture when attempting to parse an Actor ID"))]
    Capture { backtrace: Backtrace },
    #[snafu(display("No captures when attempting to parse an Actor ID"))]
    Captures { backtrace: Backtrace },
    #[snafu(display("ActivityPub request failed: {rsp:?}"))]
    FailedAp {
        rsp: Box<http::Response<bytes::Bytes>>,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to deserialize from a JSON Value: {source}"))]
    FromValue {
        source: serde_json::Error,
        backtrace: Backtrace,
    },
    // Including the URL in this variant makes using it complicated (due to borrowing);
    // where we use it we're doing:
    //     url.path_segments_mut().map_err(|_:()| IdNotABaseSnafu... )?
    // `path_segments_mut()` returns a thing that holds a mutable reference to `url`, making
    // it difficult to do anything with it in the error handler.
    #[snafu(display("The given URL cannot be a base"))]
    IdIsNotABase { backtrace: Backtrace },
    #[snafu(display(
        "We parsed a PostId out of an indielinks Post ID, but it was invalid: {source}"
    ))]
    InvalidPostId {
        source: uuid::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Could not parse {url} into a recipient"))]
    InvalidRecipient { url: Box<Url>, backtrace: Backtrace },
    #[snafu(display("We parsed a username out of an Actor ID, but it was invalid: {source}"))]
    InvalidUsername {
        #[snafu(source(from(indielinks_shared::entities::Error, Box::new)))]
        source: Box<indielinks_shared::entities::Error>,
        backtrace: Backtrace,
    },
    #[snafu(display("JSON serialization error: {source}"))]
    JsonSer { source: serde_json::Error },
    #[snafu(display("AP entities serialized to unexpected JSON types"))]
    JsonTypeMismatch { backtrace: Backtrace },
    #[snafu(display("The provided origin {provided:?} doesn't match the true origin {golden}"))]
    MismatchedOrigin {
        golden: Box<Origin>,
        provided: url::Origin,
        backtrace: Backtrace,
    },
    #[snafu(display("The object has no `id` property"))]
    NoObjectId { backtrace: Backtrace },
    #[snafu(display("The note {note:?} did not serialize to a map-- this is a bug"))]
    NoteNotMap {
        note: Box<Note>,
        backtrace: Backtrace,
    },
    #[snafu(display("Couldn't parse the object ID as an URL: {source}"))]
    ObjectId {
        source: url::ParseError,
        backtrace: Backtrace,
    },
    #[snafu(display("{url} has an opaque origin: {source}"))]
    OpaqueOrigin {
        url: Box<Url>,
        source: indielinks_shared::origin::Error,
    },
    #[snafu(display("While parsing a Post, {source}"))]
    Parse {
        source: std::fmt::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to obtain public key in PEM format; {source}"))]
    Pem {
        source: indielinks_shared::entities::Error,
    },
    #[snafu(display("Failed to obtain public key in PEM format; {source}"))]
    PickyPem {
        source: picky::key::KeyError,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to build an http Request: {source}"))]
    Request {
        source: http::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("While sending an ActivityPub request, {source}"))]
    RequestCall {
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
        backtrace: Backtrace,
    },
    #[snafu(display("While waiting to send a request, {source}"))]
    RequestReady {
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to resolve keyid {}: {source}"))]
    ResolveKeyId {
        key_id: Box<Url>,
        #[snafu(source(from(either::Either<std::convert::Infallible, indielinks_shared::service::Error>, Box::new)))]
        source: Box<either::Either<std::convert::Infallible, indielinks_shared::service::Error>>,
        // backtrace not included because it would make the error too large
    },
    #[snafu(display("Failed to resolve keyid {} because the Service wasn't ready: {source}"))]
    ResolveKeyIdReady {
        key_id: Box<Url>,
        #[snafu(source(from(either::Either<std::convert::Infallible, indielinks_shared::service::Error>, Box::new)))]
        source: Box<either::Either<std::convert::Infallible, indielinks_shared::service::Error>>,
        // backtrace not included because it would make the error too large
    },
    #[snafu(display("Failed to deserialize the request body to JSON: {source}"))]
    RspJson {
        source: serde_json::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed serializing to a JSON Value: {source}"))]
    ToValue {
        source: serde_json::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to parse an URL: {source}"))]
    UrlParse {
        source: url::ParseError,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to create an AP user ID from the account {name}: {source}"))]
    UserId {
        name: String,
        #[snafu(source(from(crate::ap_entities::Error, Box::new)))]
        source: Box<crate::ap_entities::Error>,
    },
}

type Result<T> = std::result::Result<T, Error>;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       Standard Locations                                       //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Return an URL naming a follow activity
pub fn make_follow_id(username: &Username, id: &FollowId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/follows/{id}")).context(UrlParseSnafu)
}

/// Return an URL naming a like activity
pub fn make_like_id(username: &Username, id: &LikeId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/likes/{id}")).context(UrlParseSnafu)
}

/// Return an URL naming the instance actor public key
pub fn make_instance_actor_key_id(origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/actor#main-key")).context(UrlParseSnafu)
}

/// Return an URL naming a public key
pub fn make_key_id(username: &Username, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}#main-key")).context(UrlParseSnafu)
}

/// Return an URL naming a user's "followers" collection
pub fn make_user_followers(username: &Username, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/followers")).context(UrlParseSnafu)
}

/// Return an URL naming a user's "following" collection
pub fn make_user_following(username: &Username, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/following")).context(UrlParseSnafu)
}

/// Return an URL naming an indielinks user
pub fn make_user_id(username: &Username, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}")).context(UrlParseSnafu)
}

/// Return an URL naming an indielinks user's inbox
pub fn make_user_inbox(username: &Username, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/inbox")).context(UrlParseSnafu)
}

/// Return an URL naming an indielinks user's outbox
pub fn make_user_outbox(username: &Username, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/outbox")).context(UrlParseSnafu)
}

/// Return an URL naming an indielinks user's post activity
pub fn make_user_post_id(username: &Username, postid: &PostId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/posts/{postid}")).context(UrlParseSnafu)
}

/// Return an URL naming an indielinks user's reply activity
pub fn make_user_reply_id(username: &Username, replyid: &ReplyId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/posts/{replyid}")).context(UrlParseSnafu)
}

pub fn make_post_reply_id(username: &Username, postid: &PostId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/posts/{postid}/replies")).context(UrlParseSnafu)
}

/// Return an URL naming an indielinks user's share activity
pub fn make_user_share_id(username: &Username, shareid: &ShareId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/posts/{shareid}")).context(UrlParseSnafu)
}

pub fn make_post_reply_first(username: &Username, postid: &PostId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!(
        "{origin}/users/{username}/posts/{postid}/replies?page=first"
    ))
    .context(UrlParseSnafu)
}

pub fn make_reply_reply_id(username: &Username, postid: &ReplyId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/posts/{postid}/replies")).context(UrlParseSnafu)
}

pub fn make_share_reply_id(username: &Username, postid: &ShareId, origin: &Origin) -> Result<Url> {
    Url::parse(&format!("{origin}/users/{username}/posts/{postid}/replies")).context(UrlParseSnafu)
}

pub fn make_reply_reply_first(
    username: &Username,
    postid: &ReplyId,
    origin: &Origin,
) -> Result<Url> {
    Url::parse(&format!(
        "{origin}/users/{username}/posts/{postid}/replies?page=first"
    ))
    .context(UrlParseSnafu)
}

pub fn make_share_reply_first(
    username: &Username,
    postid: &ShareId,
    origin: &Origin,
) -> Result<Url> {
    Url::parse(&format!(
        "{origin}/users/{username}/posts/{postid}/replies?page=first"
    ))
    .context(UrlParseSnafu)
}

lazy_static! {
    static ref USER_PATH: Regex =
        Regex::new("^/users/([a-zA-Z][-_.a-zA-Z0-9]+)$").unwrap(/* known good */);
}

/// Parse a [Username] from an indielinks actor ID (as an [Url])
pub fn username_from_url(origin: &Origin, url: &Url) -> Result<Username> {
    if origin
        != &Origin::new(&url.origin()).context(OpaqueOriginSnafu {
            url: Box::new(url.clone()),
        })?
    {
        return MismatchedOriginSnafu {
            golden: Box::new(origin.clone()),
            provided: url.origin(),
        }
        .fail();
    }
    USER_PATH
        .captures(url.path())
        .context(CapturesSnafu)?
        .get(1)
        .context(CaptureSnafu)?
        .as_str()
        .pipe(Username::new)
        .context(InvalidUsernameSnafu)?
        .pipe(Ok)
}

lazy_static! {
    static ref USER_POSTID_PATH: Regex = known_good!(Regex::new(
        "^/users/([a-zA-Z][-_.a-zA-Z0-9]+)/posts/([-0-9a-fA-F]{36})$"
    ));
}

/// Parse a [Username] & UUID from and indielinks post ID (as an [Url])
pub fn username_and_postid_from_url(origin: &Origin, url: &Url) -> Result<(Username, Uuid)> {
    if origin
        != &Origin::new(&url.origin()).context(OpaqueOriginSnafu {
            url: Box::new(url.clone()),
        })?
    {
        return MismatchedOriginSnafu {
            golden: Box::new(origin.clone()),
            provided: url.origin(),
        }
        .fail();
    }
    let captures = USER_POSTID_PATH
        .captures(url.path())
        .context(CapturesSnafu)?;
    match (captures.get(1), captures.get(2)) {
        (Some(u), Some(p)) => Ok((
            Username::new(u.as_str()).context(InvalidUsernameSnafu)?,
            p.as_str().parse::<Uuid>().context(InvalidPostIdSnafu)?,
        )),
        _ => CaptureSnafu.fail(),
    }
}

#[cfg(test)]
mod test_locations {
    use std::str::FromStr;

    use uuid::Uuid;

    use indielinks_shared::origin::{Host, Protocol};

    use super::*;

    #[test]
    fn test_indieweb_social_origin_mismatch() {
        let golden: Origin = (
            Protocol::Https,
            Host::new("indiepin.net").unwrap(/* known good */),
        )
            .into();
        // Origin {
        //     scheme: Https,
        //     host: RegName(
        //         RegName(
        //             "indiepin.net",
        //         ),
        //     ),
        //     port: None,
        // }

        let url = Url::parse("https://indiepin.net/users/sp1ff/posts/9e0301d1-b388-4f48-8c3f-83003457722a").unwrap(/* known good */);
        // Tuple(
        //     "https",
        //     Domain(
        //         "indiepin.net",
        //     ),
        //     443,
        // )

        assert!(&golden == &Origin::new(&url.origin()).unwrap(/* known good */));
    }

    #[test]
    fn test_username_from_url() {
        let res = username_from_url(
            &Origin::from_str("http://indiemark.local").unwrap(/* known good */),
            &Url::parse("http://indiemark.local/users/sp1ff").unwrap(/* known good */),
        );
        assert!(res.is_ok());
        let username = res.unwrap();
        assert!("sp1ff" == username.as_ref());
    }

    #[test]
    fn test_username_and_postid_from_url() {
        let url = Url::parse("http://indiemark.local/users/sp1ff/posts/36bbef8b-9922-4f6b-916b-2b2241797964").unwrap(/* known good */);
        let origin = Origin::from_str("http://indiemark.local").unwrap();
        let res = username_and_postid_from_url(&origin, &url);
        assert!(res.is_ok());
        let (username, postid) = res.unwrap();
        assert!("sp1ff" == username.as_ref());
        assert!(
            &Uuid::parse_str("36bbef8b-9922-4f6b-916b-2b2241797964").unwrap(/* known good */)
                == &postid
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       Converting to JLD                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

// The context doesn't belong in any entity; it's added to the document only at the end. This struct
// can be conveniently serialized to JSON and appended to other values on the way out.
#[derive(Clone, Debug, Serialize)]
pub struct Context {
    #[serde(rename = "@context")]
    context: Vec<Url>,
}

impl Default for Context {
    fn default() -> Self {
        Context {
            context: vec![
                Url::parse("https://www.w3.org/ns/activitystreams").unwrap(/* known good */),
                Url::parse("https://w3id.org/security/v1").unwrap(/* known good */),
            ],
        }
    }
}

/// Sum type representing the permissible values for the "type" field in a JLD document, as supported
/// by [indielinks].
///
/// [indielinks]: crate
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, PartialOrd, Serialize)]
pub enum Type {
    Accept,
    Actor,
    Announce,
    Application,
    Collection,
    CollectionPage,
    Create,
    Delete,
    Follow,
    Like,
    Note,
    Person,
    OrderedCollection,
    OrderedCollectionPage,
    Question,
}

impl std::fmt::Display for Type {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Type::Accept => "Accept",
                Type::Actor => "Person",
                Type::Announce => "Announce",
                Type::Application => "Application",
                Type::Collection => "Collection",
                Type::CollectionPage => "CollectionPage",
                Type::Create => "Create",
                Type::Delete => "Delete",
                Type::Follow => "Follow",
                Type::Like => "Like",
                Type::Note => "Note",
                Type::Person => "Person",
                Type::OrderedCollection => "OrderedCollection",
                Type::OrderedCollectionPage => "OrderedCollectionPage",
                Type::Question => "Question",
            }
        )
    }
}

/// Indicate that a given type can be serialized to a JSON-LD document
///
/// I suppose one could write a JSON-LD serde serialization format, but in keeping with the "treat
/// it as JSON" approach. I've created a very simple framework, instead. Implement this trait on any
/// type that is serializable to JSON-LD; in order to do so, you must have a compliant entity type.
pub trait ToJld: Serialize {
    fn get_type(&self) -> Type;
}

/// Newtype "proving" that the caller produced JSON-LD
#[derive(Clone, Debug)]
pub struct Jld(String);

impl Jld {
    pub fn new<T: ToJld>(value: &T, context: Option<Context>) -> Result<Jld> {
        let json_value = serde_json::to_value(value).context(JsonSerSnafu)?;
        let context = context.unwrap_or_default();
        let ctx = serde_json::to_value(context).context(JsonSerSnafu)?;
        match (json_value, ctx) {
            (Value::Object(mut val_map), Value::Object(mut ctx_map)) => {
                val_map.append(&mut ctx_map);
                val_map.insert(
                    "type".to_owned(),
                    Value::String(format!("{}", value.get_type())),
                );
                Ok(Jld(
                    serde_json::to_string(&Value::Object(val_map)).context(JsonSerSnafu)?
                ))
            }
            (Value::Null, _) => Ok(Jld(String::new())),
            _ => JsonTypeMismatchSnafu.fail(),
        }
    }
}

impl Display for Jld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl AsRef<str> for Jld {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<Jld> for bytes::Bytes {
    fn from(value: Jld) -> Self {
        value.to_string().into()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                            Entities                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// A type that will serialize to an "inline ID"
///
/// Typically, fields containing ActivityPub entities give that entity either in the form of it's
/// IRI (Internationalized Resource Identifier; typical an URL), or "inline": the field's value is a
/// JSON document representing the entity in question.
///
/// Occasionally, however, we see an entity given by an IRI *inside* a document, for instance:
///
/// ```json
/// "actor": {
///   "id": "https://hubzilla.example.org/channel/kaniini"
/// },
/// ```
///
/// So far, I've only seen this when specifying an `Actor`, but the syntax is generic, so I'm
/// not tying it to the [Actor] type in any way.q
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct InlineId {
    id: Url,
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                             Actor                                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
struct Endpoints {
    shared_inbox: Url,
}

impl Endpoints {
    pub fn new(origin: &Origin) -> Result<Endpoints> {
        Ok(Endpoints {
            shared_inbox: Url::parse(&format!("{origin}/inbox")).context(UrlParseSnafu)?,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicKey {
    id: Url,
    owner: Url,
    public_key_pem: String,
}

impl PublicKey {
    pub fn new(user: &User, origin: &Origin) -> Result<PublicKey> {
        Ok(PublicKey {
            id: make_key_id(user.username(), origin)?,
            owner: make_user_id(user.username(), origin)?,
            public_key_pem: user.pub_key().to_pem().context(PemSnafu)?,
        })
    }
    /// Create a new [PublicKey] instance given a username, hostname & public key. `proto` selects
    /// for http or https
    // This exists solely for testing purposes-- would be nice to refactor.
    pub fn from_username_and_key(
        username: &Username,
        origin: &Origin,
        pub_key: &picky::key::PublicKey,
    ) -> Result<PublicKey> {
        Ok(PublicKey {
            id: make_key_id(username, origin)?,
            owner: make_user_id(username, origin)?,
            public_key_pem: pub_key.to_pem_str().context(PickyPemSnafu)?,
        })
    }
    pub fn for_instance_actor<S: AsRef<str>>(
        origin: &Origin,
        public_key_pem: S,
    ) -> Result<PublicKey> {
        Ok(PublicKey {
            id: Url::parse(&format!("{origin}/actor#main-key")).context(UrlParseSnafu)?,
            owner: Url::parse(&format!("{origin}/actor")).context(UrlParseSnafu)?,
            public_key_pem: public_key_pem.as_ref().to_owned(),
        })
    }
    pub fn id(&self) -> &Url {
        &self.id
    }
    pub fn owner(&self) -> &Url {
        &self.owner
    }
}

impl TryFrom<PublicKey> for PickyPublicKey {
    type Error = Error;

    fn try_from(value: PublicKey) -> StdResult<Self, Self::Error> {
        PickyPublicKey::from_pem_str(&value.public_key_pem).context(PickyPemSnafu)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Actor {
    id: Url,
    // Required for Mastodon compatibility
    preferred_username: String,
    inbox: Url,
    outbox: Option<Url>,
    following: Option<Url>,
    followers: Option<Url>,
    endpoints: Option<Endpoints>,
    public_key: PublicKey,
}

impl Actor {
    /// Create a new [Actor] instance from a username & hostname; all endpoints will use https
    pub fn new(user: &User, origin: &Origin) -> Result<Actor> {
        Ok(Actor {
            id: make_user_id(user.username(), origin)?,
            preferred_username: user.username().to_string(),
            inbox: make_user_inbox(user.username(), origin)?,
            outbox: Some(make_user_outbox(user.username(), origin)?),
            following: Some(make_user_following(user.username(), origin)?),
            followers: Some(make_user_followers(user.username(), origin)?),
            endpoints: Some(Endpoints::new(origin)?),
            public_key: PublicKey::new(user, origin)?,
        })
    }
    // This is amazingly lame & is just a placeholder.
    pub fn as_html(&self) -> Result<SanitizedHtml> {
        Ok(format!(
            "<html><body>{} ({})</body></html>",
            self.preferred_username(),
            self.id()
        )
        .into())
    }
    pub fn as_jld(&self, context: Option<Context>) -> Result<Jld> {
        Jld::new(self, context)
    }
    /// Create a new [Actor] instance from a username & hostname; the endpoints will use http or
    /// https according to `proto`
    // This only exists for testing purposes... would be nice to re-factor.
    pub fn from_username_and_key(
        username: &Username,
        origin: &Origin,
        pub_key: &picky::key::PublicKey,
    ) -> Result<Actor> {
        Ok(Actor {
            id: make_user_id(username, origin)?,
            preferred_username: username.to_string(),
            inbox: make_user_inbox(username, origin)?,
            outbox: Some(make_user_outbox(username, origin)?),
            following: Some(make_user_following(username, origin)?),
            followers: Some(make_user_followers(username, origin)?),
            endpoints: Some(Endpoints::new(origin)?),
            public_key: PublicKey::from_username_and_key(username, origin, pub_key)?,
        })
    }
    pub fn id(&self) -> &Url {
        &self.id
    }
    pub fn inbox(&self) -> &Url {
        &self.inbox
    }
    pub fn outbox(&self) -> Option<&Url> {
        self.outbox.as_ref()
    }
    pub fn preferred_username(&self) -> &str {
        self.preferred_username.as_str()
    }
    pub fn picky_public_key(&self) -> Result<PickyPublicKey> {
        PickyPublicKey::from_pem_str(&self.public_key.public_key_pem).context(PickyPemSnafu)
    }
    pub fn public_key(&self) -> &PublicKey {
        &self.public_key
    }
    pub fn shared_inbox(&self) -> Option<&Url> {
        // There must be a nicer way to do this
        match self.endpoints {
            None => None,
            Some(ref x) => Some(&x.shared_inbox),
        }
    }
}

impl ToJld for Actor {
    fn get_type(&self) -> Type {
        Type::Actor
    }
}

#[cfg(test)]
mod actor_tests {
    use super::*;

    #[test]
    fn friendica_instance_actor() {
        let result = serde_json::from_str::<Actor>(
            r#"{
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {
      "vcard": "http://www.w3.org/2006/vcard/ns#",
      "dfrn": "http://purl.org/macgirvin/dfrn/1.0/",
      "diaspora": "https://diasporafoundation.org/ns/",
      "litepub": "http://litepub.social/ns#",
      "toot": "http://joinmastodon.org/ns#",
      "schema": "http://schema.org#",
      "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
      "sensitive": "as:sensitive",
      "Hashtag": "as:Hashtag",
      "directMessage": "litepub:directMessage",
      "discoverable": "toot:discoverable",
      "PropertyValue": "schema:PropertyValue",
      "value": "schema:value"
    }
  ],
  "id": "https://fr.readthefinemanual.net/friendica",
  "diaspora:guid": "c50d8dee-3762-1c2d-f60c-599076775130",
  "type": "Application",
  "inbox": "https://fr.readthefinemanual.net/friendica/inbox",
  "preferredUsername": "friendica",
  "name": "System Account",
  "url": "https://fr.readthefinemanual.net/friendica",
  "manuallyApprovesFollowers": false,
  "discoverable": false,
  "publicKey": {
    "id": "https://fr.readthefinemanual.net/friendica#main-key",
    "owner": "https://fr.readthefinemanual.net/friendica",
    "publicKeyPem": "-----BEGIN PUBLIC KEY-----\nMIICIjANBgkqhkiG9w0BAQEFAAOCAg8AMIICCgKCAgEAt7iDl6hMjDwrPmdWFyk8\nCF92nHoS+Jf13buw+wNsHIDH57Uv1nOfrtoK0ZGsEIGw/baQ67k5BgOLc17bBWV+\n+5XaNsIFU8d0vFpYeDB+Kc0SoI6d3IaKk5uunRZbo7jgfbULX8QBdv1BwGuCo6Ne\ncAh/COKqDzm+nl6uPp6Qr5cr60PDpZTSeBK6I4oMu9v519/ImSDo9zRLbvtBaR1M\nWq8F9/sFVmbBBuXogwWaO5SsJlWIOuaEkee3sKZb2nn8+5mspWdajkXCfo5UcO/s\n48+LmSKktNCjQcJfraQFYSqRCeG7UMOI3ZwHvE31BXBp+locAvmscXOwuwjWlDp1\nZpvTH5/IGY+eAKdomXj8xD0nNuKsJ5ncZfdaEeIsgHhZhebIT/cqdTbHq528LtfJ\nZe8mJGk/tDd0zvDuhmUItMwQuJ3H5oh6Kb+DmgEsBc7nzxvSw+qCw91JAG3Eqp2c\ned2Hn9AgLHOClmVeqqU1PoMj+QN+FMA5RbBBxTzIL+5ITHho5mbieaXvMbCWm7NU\nboGN/YvKfnkt6LLiOkL7kkgI/vnunXqPtEt3H1AGO82HKw0lFOt7iRgYZCPNAELl\n6LSfEaEbTu8uZ0U7BX12wH96FXYjv4hQxO52nyzGrXAzJG60w+0BonUcaP0IfN2/\ndXUbArXMpL84HlcggQDU+RUCAwEAAQ==\n-----END PUBLIC KEY-----\n"
  },
  "endpoints": {
    "sharedInbox": "https://fr.readthefinemanual.net/inbox"
  },
  "icon": {
    "type": "Image",
    "url": "https://fr.readthefinemanual.net/photo/profile/friendica.jpeg"
  },
  "generator": {
    "type": "Service",
    "name": "Friendica 'Siberian Iris' 2022.02-1449",
    "url": "https://fr.readthefinemanual.net"
  }
}"#,
        );
        assert!(result.is_ok());
    }
}

/// GoToSocial, in response to the URLs it serves as key identifiers, returns a "partial stub of the
/// actor" (see [here]). Furthermore, they say: "his may change in future as it is not compliant and
/// causes issues".
///
/// [here]: https://docs.gotosocial.org/en/latest/federation/http_signatures/
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StubbedActor {
    pub id: Url,
    // Required for Mastodon compatibility
    pub preferred_username: String,
    pub public_key: PublicKey,
}

impl ToJld for StubbedActor {
    fn get_type(&self) -> Type {
        Type::Actor
    }
}

/// The ways in which an [Actor] can be given as a JSON-LD field
///
/// This pattern could be generalized: make the entity type we're representing generic. So far,
/// however, I've only had to do this with [Actor].
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(untagged)]
pub enum ActorField {
    Inline(Box<Actor>),
    Iri(Url),
    InlineId(InlineId),
}

impl ActorField {
    /// However the [Actor] is represented, we can always, at least, get an ID naming it
    pub fn id(&self) -> &Url {
        match self {
            ActorField::Inline(actor) => actor.id(),
            ActorField::Iri(url) => url,
            ActorField::InlineId(id) => &id.id,
        }
    }
}

impl From<Url> for ActorField {
    fn from(value: Url) -> Self {
        ActorField::Iri(value)
    }
}

/// Like [Actor], the `object` field can be specified in a few ways: inline or indirectly. I have
/// yet to see an "inline ID" (as I have with [Actor]s), so I'm _still_ not going to generalize
/// this.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(untagged)]
pub enum ObjectField {
    Inline(Follow),
    Iri(Url),
}

impl ObjectField {
    pub fn resolve_object_id(&self) -> &Url {
        match &self {
            ObjectField::Inline(follow) => follow.object_id(),
            ObjectField::Iri(url) => url,
        }
    }
}

impl From<Follow> for ObjectField {
    fn from(value: Follow) -> Self {
        ObjectField::Inline(value)
    }
}

impl From<Url> for ObjectField {
    fn from(value: Url) -> Self {
        ObjectField::Iri(value)
    }
}

/// The things to which a keyId might resolve
// Ah, ActivityPub! When issuing a `GET` to a URL provided as a keyId in a signature, we
// may get a few things back:
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(untagged)]
pub enum KeyIdResponse {
    Actor(Box<Actor>),
    Key(PublicKey),
    Stub(Box<StubbedActor>),
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         InstanceActor                                          //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceActor {
    id: Url,
    // Required by Mastodon
    preferred_username: String,
    public_key: PublicKey,
    endpoints: Endpoints,
    // Required by Mastodon
    inbox: Url,
    outbox: Url,
}

impl InstanceActor {
    pub fn new<S: AsRef<str>>(origin: &Origin, public_key_pem: S) -> Result<InstanceActor> {
        Ok(InstanceActor {
            id: Url::parse(&format!("{origin}/actor")).context(UrlParseSnafu)?,
            preferred_username: format!("{}", origin.host()),
            public_key: PublicKey::for_instance_actor(origin, public_key_pem)?,
            endpoints: Endpoints::new(origin)?,
            inbox: Url::parse(&format!("{origin}/actor/inbox")).context(UrlParseSnafu)?,
            outbox: Url::parse(&format!("{origin}/actor/outbox")).context(UrlParseSnafu)?,
        })
    }
}

impl ToJld for InstanceActor {
    fn get_type(&self) -> Type {
        Type::Application
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                            Announce                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// In general, an [Announce] "indicates that the actor is calling the target's attention the
/// object" (per the [Activity Volcabulary]), but in practice, I've only seen this as some instance
/// notifying us that one of our user's posts has been shared.
///
/// [Activity Volcabulary]: https://www.w3.org/TR/activitystreams-vocabulary/#dfn-announce
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Announce {
    // Could be replaced with `ObjectField`
    object: Url,
    id: Url,
    actor: ActorField,
    published: DateTime<Utc>,
    to: Vec<Url>,
    cc: Option<Vec<Url>>,
}

impl Announce {
    pub fn actor(&self) -> &Url {
        self.actor.id()
    }
    pub fn id(&self) -> &Url {
        &self.id
    }
    pub fn object(&self) -> &Url {
        &self.object
    }
    pub fn published(&self) -> &DateTime<Utc> {
        &self.published
    }
    pub fn to(&self) -> impl Iterator<Item = &Url> {
        self.to.iter()
    }
    pub fn cc(&self) -> Option<impl Iterator<Item = &Url>> {
        self.cc.as_ref().map(|x| x.iter())
    }
    pub fn from_outgoing_reply(
        reply: &OutgoingReply,
        username: &Username,
        origin: &Origin,
    ) -> Result<Self> {
        let object = make_user_reply_id(username, &reply.id(), origin)?;
        let mut id = object.clone();
        id.path_segments_mut()
            .map_err(|_| IdIsNotABaseSnafu.build())?
            .push("activity");
        Ok(Announce {
            object,
            id,
            actor: ActorField::Iri(make_user_id(username, origin)?),
            published: reply.posted(),
            to: vec![Url::parse("https://www.w3.org/ns/activitystreams#Public")
                .context(UrlParseSnafu)?],
            cc: Some(vec![make_user_followers(username, origin)?]),
        })
    }
    pub fn from_outgoing_share(
        share: &OutgoingShare,
        username: &Username,
        origin: &Origin,
    ) -> Result<Self> {
        let mut id = make_user_share_id(username, &share.id(), origin)?;
        id.path_segments_mut()
            .map_err(|_| IdIsNotABaseSnafu.build())?
            .push("activity");
        Ok(Announce {
            object: share.in_reply_to().clone().into(),
            id,
            actor: ActorField::Iri(make_user_id(username, origin)?),
            published: share.posted(),
            to: vec![Url::parse("https://www.w3.org/ns/activitystreams#Public")
                .context(UrlParseSnafu)?],
            cc: Some(vec![make_user_followers(username, origin)?]),
        })
    }
}

impl ToJld for Announce {
    fn get_type(&self) -> Type {
        Type::Announce
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                             Delete                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Delete {
    id: Url,
    actor: Url,
    to: Vec<Url>,
    cc: Vec<Url>,
    object: Url,
}

impl Delete {
    pub fn object(&self) -> &Url {
        &self.object
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                             Follow                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// The `actor` is following (or wishes to follow) the entity named in `object`
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Follow {
    // Could be replaced with `ObjectField`
    object: Url,
    id: Url,
    actor: ActorField,
}

impl Follow {
    pub fn new(object: Url, id: Url, actor: Url) -> Follow {
        Follow {
            object,
            id,
            actor: ActorField::Iri(actor),
        }
    }
    /// Retrieve the `id` property of the `actor` attribute of this follow request
    pub fn actor_id(&self) -> &Url {
        match &self.actor {
            ActorField::Inline(follow_actor) => follow_actor.id(),
            ActorField::Iri(id) => id,
            ActorField::InlineId(inline_id) => &inline_id.id,
        }
    }
    pub fn object_id(&self) -> &Url {
        &self.object
    }
}

impl ToJld for Follow {
    fn get_type(&self) -> Type {
        Type::Follow
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                             Accept                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// "Indicates that the `actor` accepts the `object`" ([Activity Volcabulary])
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Accept {
    object: ObjectField,
    actor: ActorField,
}

impl Accept {
    /// Create an [Accept] for a [Follow] request
    ///
    /// [Accept]: https://www.w3.org/TR/activitystreams-vocabulary/#dfn-accept
    /// [Follow]: https://www.w3.org/TR/activitystreams-vocabulary/#dfn-follow
    pub fn for_follow(followed: &Username, follow_req: &Follow, origin: &Origin) -> Result<Accept> {
        Ok(Accept {
            object: ObjectField::Inline(follow_req.clone()),
            actor: ActorField::Iri(make_user_id(followed, origin)?),
        })
    }
    pub fn new(object: ObjectField, actor: ActorField) -> Accept {
        Accept { object, actor }
    }
    pub fn object_id(&self) -> &Url {
        self.object.resolve_object_id()
    }
}

impl ToJld for Accept {
    fn get_type(&self) -> Type {
        Type::Accept
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                              Like                                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// The `actor` likes the `object`.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Like {
    // Could be replaced with `ObjectField`
    object: Url,
    id: Url,
    actor: ActorField,
}

impl Like {
    pub fn new(object: Url, id: Url, actor: ActorField) -> Like {
        Like { object, id, actor }
    }
    pub fn actor_id(&self) -> &Url {
        self.actor.id()
    }
    pub fn id(&self) -> &Url {
        &self.id
    }
    pub fn object(&self) -> &Url {
        &self.object
    }
}

impl ToJld for Like {
    fn get_type(&self) -> Type {
        Type::Like
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                              Undo                                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// The `actor` wishes to retract, or undo `object`
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Undo {
    object: ObjectField,
    actor: ActorField,
}

impl Undo {
    pub fn actor_id(&self) -> &Url {
        self.actor.id()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                              Note                                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum NoteField {
    // Cf. https://rust-lang.github.io/rust-clippy/rust-1.94.0/index.html#large_enum_variant
    Inline(Box<Note>),
    Iri(Url),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepliesPage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<Url>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<Url>,
    pub part_of: Url,
    pub items: Vec<NoteField>,
}

impl ToJld for RepliesPage {
    fn get_type(&self) -> Type {
        Type::CollectionPage
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum FirstField {
    Inline(RepliesPage),
    Iri(Url),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Replies {
    // "id":"https://indieweb.social/users/sp1ff/status/abc.../replies",
    id: Url,
    // Sometimes the first page is included inline, sometimes we just get the URL
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first: Option<FirstField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    total_items: Option<usize>,
}

impl Replies {
    pub fn empty(origin: &Origin, username: &Username, postid: &PostId) -> Result<Self> {
        Ok(Replies {
            id: make_post_reply_id(username, postid, origin)?,
            first: Some(FirstField::Iri(make_post_reply_first(
                username, postid, origin,
            )?)),
            total_items: Some(0),
        })
    }
    pub fn empty_for_reply(origin: &Origin, username: &Username, postid: &ReplyId) -> Result<Self> {
        Ok(Replies {
            id: make_reply_reply_id(username, postid, origin)?,
            first: None,
            total_items: Some(0),
        })
    }
    pub fn empty_for_share(origin: &Origin, username: &Username, postid: &ShareId) -> Result<Self> {
        Ok(Replies {
            id: make_share_reply_id(username, postid, origin)?,
            first: None,
            total_items: Some(0),
        })
    }
    pub fn new(id: Url, first: Option<Url>, total_items: Option<usize>) -> Self {
        Self {
            id,
            first: first.map(FirstField::Iri),
            total_items,
        }
    }
    pub fn first(&self) -> Option<&FirstField> {
        self.first.as_ref()
    }
    pub fn id(&self) -> &Url {
        &self.id
    }
}

impl ToJld for Replies {
    fn get_type(&self) -> Type {
        Type::Collection
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum RepliesField {
    Inline(Box<Replies>),
    Iri(Url),
}

impl RepliesField {
    pub fn id(&self) -> &Url {
        match self {
            RepliesField::Inline(replies) => replies.id(),
            RepliesField::Iri(url) => url,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum UrlType {
    Url(Url),
    Link(Link),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum UrlField {
    Single(Box<UrlType>),
    Multiple(Vec<UrlType>),
}

/// "Represents a short written work typically less than a single paragraph in length." ([Activity
/// Volcabulary])
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Note {
    id: Url,
    summary: Option<String>,
    in_reply_to: Option<Url>,
    published: DateTime<Utc>,
    url: Option<UrlField>,
    attributed_to: Url,
    to: Vec<Url>,
    cc: Option<Vec<Url>>,
    content: SanitizedHtml,
    // Should be using crate `isolang`: <https://docs.rs/isolang/latest/isolang/>
    content_map: Option<HashMap<String, SanitizedHtml>>,
    replies: Option<RepliesField>,
    // Yet to be implemented:
    // - tag
    // - likes (Collection)
    // - shares (Collection)
}

// Not sure where this belongs, but since this module is the only place it's called at the moment,
// I'm going to leave it here.
fn parse_post(origin: &Origin, post: &Post) -> Result<SanitizedHtml> {
    let untagged = match post.notes() {
        // Lame-- just include `s` verbatim
        Some(s) => format!("<a href=\"{}\">{}</a>: {}", post.url(), post.title(), s),
        None => format!("<a href=\"{}\">{}</a>", post.url(), post.title()),
    };

    let tagline = post
        .tags()
        .map(|t| {
            format!(
                "<a href=\"{}/tags/{}\" class=\"hashtag\">#{}</a>",
                origin,
                t.as_ref(),
                t.as_ref()
            )
        })
        .collect::<Vec<String>>()
        .join(" ");

    let html = if tagline.is_empty() {
        untagged
    } else {
        format!("{untagged} {tagline}")
    };

    let ParseResult { html, .. } = parse(&html).context(ParseSnafu)?;
    Ok(html)
}

impl Note {
    pub fn new(post: &Post, username: &Username, origin: &Origin) -> Result<Note> {
        let post_html = parse_post(origin, post)?;
        Ok(Note {
            id: make_user_post_id(username, &post.id(), origin)?,
            // Not sure what I want to do with this; Mastodon sets it to null.
            summary: None,
            in_reply_to: None,
            published: post.posted(),
            // Setting this to the same value as `id` for now, but Mastodon sets them to different
            // values: `http://indieweb.social/users/sp1ff/statuses/...` versus
            // `http://indieweb.social/@sp1ff/...`
            url: Some(UrlField::Single(Box::new(UrlType::Url(make_user_post_id(
                username,
                &post.id(),
                origin,
            )?)))),
            attributed_to: make_user_id(username, origin)?,
            to: vec![Url::parse("https://www.w3.org/ns/activitystreams#Public")
                .context(UrlParseSnafu)?],
            cc: Some(vec![make_user_followers(username, origin)?]),
            content: post_html.clone(),
            content_map: Some(HashMap::from([("en".to_owned(), post_html)])),
            replies: Some(RepliesField::Inline(Box::new(Replies::empty(
                origin,
                username,
                &post.id(),
            )?))),
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub fn new_from_parts<T, U>(
        id: Url,
        in_reply_to: Option<Url>,
        url: Option<Url>,
        attributed_to: Url,
        to: T,
        cc: U,
        content: SanitizedHtml,
        replies: Replies,
    ) -> Result<Note>
    where
        T: Iterator<Item = Url>,
        U: Iterator<Item = Url>,
    {
        Ok(Note {
            id,
            summary: None,
            in_reply_to,
            published: Utc::now(),
            url: url.map(|url| UrlField::Single(Box::new(UrlType::Url(url)))),
            attributed_to,
            to: to.collect::<Vec<Url>>(),
            cc: Some(cc.collect::<Vec<Url>>()),
            content: content.clone(),
            content_map: Some(HashMap::from([("en".to_owned(), content)])),
            replies: Some(RepliesField::Inline(Box::new(replies))),
        })
    }
    pub fn from_reply(reply: &OutgoingReply, username: &Username, origin: &Origin) -> Result<Note> {
        let ParseResult { html, .. } = parse(reply.content()).context(ParseSnafu)?;
        Ok(Note {
            id: make_user_reply_id(username, &reply.id(), origin)?,
            summary: None,
            in_reply_to: Some(reply.in_reply_to().clone().into()),
            published: reply.posted(),
            // Setting this to the same value as `id` for now, but Mastodon sets them to different
            // values: `http://indieweb.social/users/sp1ff/statuses/...` versus
            // `http://indieweb.social/@sp1ff/...`
            url: Some(UrlField::Single(Box::new(UrlType::Url(
                make_user_reply_id(username, &reply.id(), origin)?,
            )))),
            attributed_to: make_user_id(username, origin)?,
            to: vec![Url::parse("https://www.w3.org/ns/activitystreams#Public")
                .context(UrlParseSnafu)?],
            cc: Some(vec![make_user_followers(username, origin)?]),
            content: html.clone(),
            content_map: Some(HashMap::from([("en".to_owned(), html)])),
            replies: Some(RepliesField::Inline(Box::new(Replies::empty_for_reply(
                origin,
                username,
                &reply.id(),
            )?))),
        })
    }
    pub fn from_share(share: &OutgoingShare, username: &Username, origin: &Origin) -> Result<Note> {
        let ParseResult { html, .. } = parse(share.content()).context(ParseSnafu)?;
        Ok(Note {
            id: make_user_share_id(username, &share.id(), origin)?,
            summary: None,
            in_reply_to: Some(share.in_reply_to().clone().into()),
            published: share.posted(),
            // Setting this to the same value as `id` for now, but Mastodon sets them to different
            // values: `http://indieweb.social/users/sp1ff/statuses/...` versus
            // `http://indieweb.social/@sp1ff/...`
            url: Some(UrlField::Single(Box::new(UrlType::Url(
                make_user_share_id(username, &share.id(), origin)?,
            )))),
            attributed_to: make_user_id(username, origin)?,
            to: vec![Url::parse("https://www.w3.org/ns/activitystreams#Public")
                .context(UrlParseSnafu)?],
            cc: Some(vec![make_user_followers(username, origin)?]),
            content: html.clone(),
            content_map: Some(HashMap::from([("en".to_owned(), html)])),
            replies: Some(RepliesField::Inline(Box::new(Replies::empty_for_share(
                origin,
                username,
                &share.id(),
            )?))),
        })
    }
    pub fn from_incoming_reply(
        reply: &IncomingReply,
        username: &Username,
        origin: &Origin,
    ) -> Result<Note> {
        // I'm uneasy with this implementation; the problem is that when handling incoming replies,
        // I'm discarding the to` and `cc` fields, meaning that I can't really restore them, here.
        // Fixing that would require a schema update, and I'd like to see how this works, first.
        let id = reply.ap_reply_id().clone();

        let public: Url = known_good!("https://www.w3.org/ns/activitystreams#Public".parse());
        let (to, cc) = match reply.visibility() {
            Visibility::Public => (
                vec![public],
                vec![reply
                    .attributed_to()
                    .join("followers")
                    .context(UrlParseSnafu)?],
            ),
            Visibility::Unlisted => (
                vec![reply
                    .attributed_to()
                    .join("followers")
                    .context(UrlParseSnafu)?],
                vec![public],
            ),
            Visibility::Followers => (
                vec![reply
                    .attributed_to()
                    .join("followers")
                    .context(UrlParseSnafu)?],
                vec![],
            ),
            // Super-lame: this should be: `to` contains actor IDs, `cc` is empty
            Visibility::DirectMessage => (vec![], vec![]),
        };

        let content = parse(reply.content()).context(ParseSnafu)?.html;

        Ok(Self {
            id: id.clone(),
            summary: None,
            in_reply_to: match reply.in_reply_to() {
                InReply::Post(post_id) => Some(make_user_post_id(username, post_id, origin)?),
                InReply::Reply(reply_id) => Some(make_reply_reply_id(username, reply_id, origin)?),
                InReply::Share(share_id) => Some(make_share_reply_id(username, share_id, origin)?),
            },
            published: *reply.received(),
            url: None,
            attributed_to: reply.attributed_to().clone(),
            to,
            cc: Some(cc),
            content,
            // Lame: how do I know the language of `content`?
            content_map: Default::default(),
            replies: reply.replies().map(|reply| {
                RepliesField::Inline(Box::new(Replies::new(reply.clone(), None, None)))
            }),
        })
    }
    // Ack! Placeholder!
    pub fn as_html(&self) -> Result<SanitizedHtml> {
        Ok(self.content().clone())
    }
    pub fn as_jld(&self, context: Option<Context>) -> Result<Jld> {
        Jld::new(self, context)
    }
    pub fn attributed_to(&self) -> &Url {
        &self.attributed_to
    }
    pub fn content(&self) -> &SanitizedHtml {
        &self.content
    }
    pub fn id(&self) -> &Url {
        &self.id
    }
    pub fn in_reply_to(&self) -> Option<&Url> {
        self.in_reply_to.as_ref()
    }
    pub fn to(&self) -> impl Iterator<Item = &Url> {
        self.to.iter()
    }
    pub fn cc(&self) -> Option<impl Iterator<Item = &Url>> {
        self.cc.as_ref().map(|x| x.iter())
    }
    pub fn url(&self) -> Option<&UrlField> {
        self.url.as_ref()
    }
    pub fn published(&self) -> &DateTime<Utc> {
        &self.published
    }
    pub fn replies(&self) -> Option<&RepliesField> {
        self.replies.as_ref()
    }
}

impl ToJld for Note {
    fn get_type(&self) -> Type {
        Type::Note
    }
}

impl From<Question> for Note {
    fn from(value: Question) -> Self {
        Self {
            id: value.id,
            summary: value.summary,
            in_reply_to: value.in_reply_to,
            published: value.published,
            url: value
                .url
                .map(|url| UrlField::Single(Box::new(UrlType::Url(url)))),
            attributed_to: value.attributed_to,
            to: value.to,
            cc: Some(value.cc),
            content: value.content,
            content_map: value.content_map,
            replies: value.replies.map(|x| RepliesField::Inline(Box::new(x))),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                            Question                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

// {
//     "type": "Note",
//     "name": "Tea",
//     "replies": {
//         "type": "Collection",
//         "totalItems": 91
//     }
// }
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Choice {
    r#type: Type,
    name: NonEmptyString,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum Choices {
    OneOf(NEVec<Choice>),
    AnyOf(NEVec<Choice>),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Question {
    id: Url,
    summary: Option<String>,
    in_reply_to: Option<Url>,
    published: DateTime<Utc>,
    url: Option<Url>,
    attributed_to: Url,
    to: Vec<Url>,
    cc: Vec<Url>,
    content: SanitizedHtml,
    // Should be using crate `isolang`: <https://docs.rs/isolang/latest/isolang/>
    content_map: Option<HashMap<String, SanitizedHtml>>,
    #[serde(flatten)]
    choices: Option<Choices>,
    replies: Option<Replies>,
    // Yet to be implemented:
    // - tag
    // - likes (Collection)
    // - shares (Collection)
}

impl ToJld for Question {
    fn get_type(&self) -> Type {
        Type::Question
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                             Create                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type")]
#[allow(clippy::large_enum_variant)]
pub enum CreateObject {
    Note(Note),
    Question(Question),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Create {
    id: Url,
    actor: Url,
    published: DateTime<Utc>,
    to: Vec<Url>,
    cc: Option<Vec<Url>>,
    object: CreateObject,
}

impl Create {
    pub fn from_parts<T, U>(
        mut id: Url,
        actor: Url,
        to: T,
        cc: U,
        object: CreateObject,
    ) -> Result<Self>
    where
        T: Iterator<Item = Url>,
        U: Iterator<Item = Url>,
    {
        id.path_segments_mut()
            .map_err(|_| IdIsNotABaseSnafu.build())?
            .push("activity");
        Ok(Self {
            id,
            actor,
            published: Utc::now(),
            to: to.collect::<Vec<Url>>(),
            cc: Some(cc.collect::<Vec<Url>>()),
            object,
        })
    }

    pub fn actor(&self) -> &Url {
        &self.actor
    }
    pub fn object(&self) -> &CreateObject {
        &self.object
    }
    pub fn id(&self) -> &Url {
        &self.id
    }
    pub fn to(&self) -> impl Iterator<Item = &Url> {
        self.to.iter()
    }
    pub fn cc(&self) -> Option<impl Iterator<Item = &Url>> {
        self.cc.as_ref().map(|x| x.iter())
    }
    pub fn published(&self) -> &DateTime<Utc> {
        &self.published
    }
    pub fn object_id(&self) -> Result<Url> {
        match self.object {
            CreateObject::Note(ref note) => Ok(note.id.clone()),
            CreateObject::Question(ref question) => Ok(question.id.clone()),
        }
    }
}

impl TryFrom<Note> for Create {
    type Error = Error;

    fn try_from(note: Note) -> std::result::Result<Self, Self::Error> {
        let mut id = note.id.clone();
        id.path_segments_mut()
            .map_err(|_| IdIsNotABaseSnafu.build())?
            .push("activity");
        Ok(Create {
            id,
            actor: note.attributed_to.clone(),
            published: note.published,
            to: note.to.clone(),
            cc: note.cc.clone(),
            object: CreateObject::Note(note),
        })
    }
}

impl ToJld for Create {
    fn get_type(&self) -> Type {
        Type::Create
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                             Outbox                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Outbox {
    // "id":"https://indieweb.social/users/sp1ff/outbox",
    pub id: Url,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_items: Option<usize>,
    pub first: Url,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<Url>,
}

impl ToJld for Outbox {
    fn get_type(&self) -> Type {
        Type::OrderedCollection
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                          Outbox page                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboxPage {
    pub id: Url,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<Url>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev: Option<Url>,
    pub part_of: Url,
    pub ordered_items: Vec<AnnounceOrCreate>,
}

impl ToJld for OutboxPage {
    fn get_type(&self) -> Type {
        Type::OrderedCollectionPage
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////

// This is the interesting bit: when implementing the user inbox, the payload could
// be any of the following:
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "type")]
pub enum InboxPayload {
    Follow(Follow),
    Like(Like),
    Undo(Undo),
    Accept(Accept),
}

/// A "share" of an indielinks user post
// When another user "shares" an indielinks post, it arrives at the instance's shared inbox in the
// form of an `Announce` (typically of a `Note`). If we just represented this in users' Home
// timelines, it would be indistinguishable from the original author's `Note`. This type gives us a
// way of distinguishing between the two.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Share {
    /// ActivityPub ID of the _share_ not the underlying note!
    id: Url,
    /// The actor who shared this content
    actor: Url,
    published: DateTime<Utc>,
    original_id: Url,
    content: SanitizedHtml,
}

impl Share {
    pub fn from_parts(
        id: Url,
        actor: Url,
        published: DateTime<Utc>,
        original_id: Url,
        content: SanitizedHtml,
    ) -> Self {
        Self {
            id,
            actor,
            published,
            original_id,
            content,
        }
    }
    pub fn actor(&self) -> &Url {
        &self.actor
    }
    pub fn id(&self) -> &Url {
        &self.id
    }
    pub fn published(&self) -> &DateTime<Utc> {
        &self.published
    }
}

/// An element in a user's Home timeline
// User Home timelines store these
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Item {
    /// This could be a new [Note] posted by a follow, a mention, or a reply
    Note(Box<Note>),
    /// A share of an indielinks users' [Note]
    Share(Box<Share>),
}

impl From<Item> for FeedPost {
    fn from(value: Item) -> Self {
        match value {
            Item::Note(note) => FeedPost {
                id: note.id,
                actor: note.attributed_to,
                in_reply_to: note.in_reply_to,
                published: note.published,
                content: note.content.to_string(),
            },
            Item::Share(share) => FeedPost {
                id: share.id,
                actor: share.actor,
                in_reply_to: None,
                published: share.published,
                content: share.content.to_string(),
            },
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type")]
#[allow(clippy::large_enum_variant)]
pub enum AnnounceOrCreate {
    Announce(Announce),
    Create(Create),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type")]
#[allow(clippy::large_enum_variant)]
pub enum AnnounceCreateOrDelete {
    Announce(Announce),
    Create(Create),
    Delete(Delete),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Recipient {
    Direct(Username),
    // The `Url` is the ActivityPub ID of the actor being followed
    Followers(Url),
}

impl Recipient {
    pub fn is_direct(&self) -> bool {
        match self {
            Recipient::Direct(_) => true,
            Recipient::Followers(_) => false,
        }
    }
    pub fn new(origin: &Origin, url: &Url) -> Result<Recipient> {
        if url.path().ends_with("/followers") {
            let mut actor = url.clone();
            actor
                .path_segments_mut()
                .map_err(|_err| {
                    CannotBeABaseSnafu {
                        url: Box::new(url.clone()),
                    }
                    .build()
                })?
                .pop();
            Ok(Recipient::Followers(actor))
        } else {
            Ok(Recipient::Direct(username_from_url(origin, url)?))
        }
    }
}

/// This is a collection of unit tests, shamelessly stolen from [Pleroma].
///
/// [Pleroma]: https://git.pleroma.social/pleroma/pleroma.git
///
/// I occasionally consider write a custom integration test, storing each message in a little file
/// on-disk and driving the test suite off walking them. I'm still not convinced of the value over
/// what I'm doing here.
#[cfg(test)]
mod test {
    use std::{collections::HashSet, str::FromStr};

    use indielinks_shared::entities::UserId;

    use super::*;

    /// Check & be sure my scheme for serializing & deserializing sum types whose variants are
    /// ActivityPub entities is working
    #[test]
    fn serde_sum_type() {
        let now = Utc::now();
        let url = "https://indiemark.local/posts/1234".to_owned();
        let post = Post::new(
            &url.try_into().unwrap(/* known good */),
            &PostId::default(),
            &UserId::default(),
            &now.clone(),
            "Example",
            None,
            &HashSet::new(),
            true,
            true,
        );
        let username = Username::new("johndoe").unwrap(/* known good */);
        let origin = Origin::from_str("https://indiemark.local").unwrap(/* known good */);
        let note =
            CreateObject::Note(Note::new(&post, &username, &origin).unwrap(/* known good */));

        let value = serde_json::to_value(&note).unwrap(/* known good */);
        let val = value.get("type").cloned();
        assert!(val.is_some(), "Missing `type` field!");

        let val = val.unwrap();
        assert!(val.as_str().is_some(), "`type` field isn't a string!");
        assert_eq!(val.as_str().unwrap(), "Note");

        let new_note = serde_json::from_value::<CreateObject>(value).unwrap(/* known good */);
        assert_eq!(note, new_note);
    }

    /// This is `mastodon-accept-activity.json`
    #[test]
    fn test_accept_mastodon() {
        let result = serde_json::from_str::<Accept>(
            r##"{
  "type": "Accept",
  "signature": {
    "type": "RsaSignature2017",
    "signatureValue": "rBzK4Kqhd4g7HDS8WE5oRbWQb2R+HF/6awbUuMWhgru/xCODT0SJWSri0qWqEO4fPcpoUyz2d25cw6o+iy9wiozQb3hQNnu69AR+H5Mytc06+g10KCHexbGhbAEAw/7IzmeXELHUbaqeduaDIbdt1zw4RkwLXdqgQcGXTJ6ND1wM3WMHXQCK1m0flasIXFoBxpliPAGiElV8s0+Ltuh562GvflG3kB3WO+j+NaR0ZfG5G9N88xMj9UQlCKit5gpAE5p6syUsCU2WGBHywTumv73i3OVTIFfq+P9AdMsRuzw1r7zoKEsthW4aOzLQDi01ZjvdBz8zH6JnjDU7SMN/Ig==",
    "creator": "http://mastodon.example.org/users/admin#main-key",
    "created": "2018-02-17T14:36:41Z"
  },
  "object": {
    "type": "Follow",
    "object": "http://mastodon.example.org/users/admin",
    "id": "http://localtesting.pleroma.lol/users/lain#follows/4",
    "actor": "http://localtesting.pleroma.lol/users/lain"
  },
  "nickname": "lain",
  "id": "http://mastodon.example.org/users/admin#accepts/follows/4",
  "actor": "http://mastodon.example.org/users/admin",
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {
      "toot": "http://joinmastodon.org/ns#",
      "sensitive": "as:sensitive",
      "ostatus": "http://ostatus.org#",
      "movedTo": "as:movedTo",
      "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
      "inReplyToAtomUri": "ostatus:inReplyToAtomUri",
      "conversation": "ostatus:conversation",
      "atomUri": "ostatus:atomUri",
      "Hashtag": "as:Hashtag",
      "Emoji": "toot:Emoji"
    }
  ]
}"##,
        );
        assert!(result.is_ok());
        let accept = result.unwrap(/* known good */);
        assert_eq!(
            accept.object,
            ObjectField::Inline(Follow::new(
                Url::parse(
                "http://mastodon.example.org/users/admin").unwrap(/* known good */),
                Url::parse("http://localtesting.pleroma.lol/users/lain#follows/4").unwrap(/* known good */),
                Url::parse("http://localtesting.pleroma.lol/users/lain").unwrap(/* known good */)
            ))
        );
    }

    /// Test an Actor as represented by Pixelfed
    ///
    /// Downloaded manually from pixelfed in late 2024 or early 2025
    #[test]
    fn test_actor_pixelfed() {
        let result = serde_json::from_str::<Actor>(
            r##"{
    "@context":[
	    "https://w3id.org/security/v1","https://www.w3.org/ns/activitystreams",
	    {"toot":"http://joinmastodon.org/ns#",
	     "manuallyApprovesFollowers":"as:manuallyApprovesFollowers",
	     "alsoKnownAs":{"@id":"as:alsoKnownAs","@type":"@id"},
	     "movedTo":{"@id":"as:movedTo","@type":"@id"},
	     "indexable":"toot:indexable",
	     "suspended":"toot:suspended"
	    }],
    "id":"https://pixelfed.social/users/dansup",
    "type":"Person",
    "following":"https://pixelfed.social/users/dansup/following",
    "followers":"https://pixelfed.social/users/dansup/followers",
    "inbox":"https://pixelfed.social/users/dansup/inbox",
    "outbox":"https://pixelfed.social/users/dansup/outbox",
    "preferredUsername":"dansup",
    "name":"dansup",
    "summary":"Hi, I'm the developer behind <a class=\"u-url mention\" href=\"https://pixelfed.social/Pixelfed\" rel=\"external nofollow noopener\" target=\"_blank\">@Pixelfed</a>! nnAlso <a class=\"u-url list-slug\" href=\"https://pixelfed.social/@dansup@mastodon.social\" rel=\"external nofollow noopener\" target=\"_blank\">@dansup@mastodon.social</a> nnhe/him u00b7 canada u00b7 ud83cudff3ufe0fu200dud83cudf08nn<a href=\"https://pixelfed.social/discover/tags/pixelfed?src=hash\" title=\"#pixelfed\" class=\"u-url hashtag\" rel=\"external nofollow noopener\">#pixelfed</a> <a href=\"https://pixelfed.social/discover/tags/design?src=hash\" title=\"#design\" class=\"u-url hashtag\" rel=\"external nofollow noopener\">#design</a> <a href=\"https://pixelfed.social/discover/tags/webdev?src=hash\" title=\"#webdev\" class=\"u-url hashtag\" rel=\"external nofollow noopener\">#webdev</a> <a href=\"https://pixelfed.social/discover/tags/pixelfedApp?src=hash\" title=\"#pixelfedApp\" class=\"u-url hashtag\" rel=\"external nofollow noopener\">#pixelfedApp</a> <a href=\"https://pixelfed.social/discover/tags/supApp?src=hash\" title=\"#supApp\" class=\"u-url hashtag\" rel=\"external nofollow noopener\">#supApp</a> <a href=\"https://pixelfed.social/discover/tags/loops?src=hash\" title=\"#loops\" class=\"u-url hashtag\" rel=\"external nofollow noopener\">#loops</a> <a href=\"https://pixelfed.social/discover/tags/fedi22?src=hash\" title=\"#fedi22\" class=\"u-url hashtag\" rel=\"external nofollow noopener\">#fedi22</a>\",\"url\":\"https://pixelfed.social/dansup",
    "manuallyApprovesFollowers":false,
    "indexable":true,
    "published":"2018-06-01T00:00:00Z",
    "publicKey":{
	"id":"https://pixelfed.social/users/dansup#main-key",
	"owner":"https://pixelfed.social/users/dansup",
	"publicKeyPem":"-----BEGIN PUBLIC KEY-----nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAn9TEqiXOvCKBS7dK8+ZVncO/UmPRejL77hmO74sHIyteJVHUhnhzBz3PAWaQWdv9A4ViL8ghhSV50NzO6HIrknzlclmK0GeGrxRFDBLGHpa4KFErqcQgIG3uRjJ5UDhUijEsbusmnVhpLWUFEO7Atwnbhd/XVciruF6ea3ryyco6ZES7IHKdUBwM3IKpZqIb/h2ObXcVVC1I2oggHRxR+ePnqst0qU31MryUkBqX7DVcNV/yXdRUuEc+ZiK/rNkr3RCzE3J7PePH5RNpJDIfj4Jnn+lW7ErT5Susn1+VHP7NHpAK8pe8atUpXEtogAbgt7KYi0Kq+XCxLv7YZuOqSaX2pnZwIDAQABn-----END PUBLIC KEY-----n"},
    "icon":{"type":"Image","mediaType":"image/jpeg",
	    "url":"https://pixelfed.social/storage/avatars/000/000/000/000/000/000/2/mLZr2R47XEwbmasH2M3P_avatar.jpg?v=57"},
    "endpoints":{"sharedInbox":"https://pixelfed.social/f/inbox"}}
"##,
        );
        assert!(result.is_ok());
    }

    /// `hubzilla-actor.json`
    #[test]
    fn test_actor_hubzilla() {
        let result = serde_json::from_str::<Actor>(
            r##"{"@context":["https://www.w3.org/ns/activitystreams","https://w3id.org/security/v1","https://hub.somaton.com/apschema/v1.9"],"type":"Person","id":"https://hub.somaton.com/channel/testc6","preferredUsername":"testc6","name":"testc6 lala","updated":"2021-08-29T10:07:23Z","icon":{"type":"Image","mediaType":"image/png","updated":"2021-10-09T04:54:35Z","url":"https://hub.somaton.com/photo/profile/l/33","height":300,"width":300},"url":"https://hub.somaton.com/channel/testc6","publicKey":{"id":"https://hub.somaton.com/channel/testc6","owner":"https://hub.somaton.com/channel/testc6","publicKeyPem":"-----BEGIN PUBLIC KEY-----\nMIICIjANBgkqhkiG9w0BAQEFAAOCAg8AMIICCgKCAgEAq5ep+6MhhaAiqZSd8nXe\nUAokXNgqTr/DjUic5VDudjQgvetchaiBUieBnqpJSPNNAvvf6Qs4eDW4w2JQeA6y\nqEplKrmb8l1EyhwXeFLDUGQdf0f6hg++x5mIrO6uX0tlQGU6nutvhItn6JMZc5GU\nv3C/UW0OfHCCdHSGZ/1nIqq1P98FqF0+PA1pvTHCkLr4kcKzfpmkLjsccUSq0FGh\nQF+paW9FU89o4hkaH/X3E/Ac7DL8zgcyt29KSj4eUIvjBIEPAMdRno345fiZ+QYr\nlYQYaBC2gvozjxtxl9MyfqjBRzfl9VDHzoDvMn5+LD5dCRB1zOESv/b3EpiHYqXl\nwiPzP9az8e8cw6D72n/Mlrf27yIuVAdwaGdbAwekjIQZHIDoP0XNnA5i31RLpEMI\nbNpH47ChtjxeilQZ3va6qIShYfGlndpy/rx4i4Yt4xIG+BbGb/dWo3AbtHi64fPZ\nMoLuR71sEBe7uAvalJ+lopxuQ2qLJpCInukQ13p/G/n9tVDwbfGyumzr5hHk7JoY\nN+JqH737MCZqb9dRDof+fju58GY1VzFjBph38sHYJh0ykA+2BzYU2+nT7CDXfKWA\nsmHhizp7haoPjl/yclZG5FJwg3oqHTD14dASUs+OI4K+Q//74wfb4/6E3CDyOkW3\nUj+8TPZooKulxtQ9ezergr0CAwEAAQ==\n-----END PUBLIC KEY-----\n"},"outbox":"https://hub.somaton.com/outbox/testc6","inbox":"https://hub.somaton.com/inbox/testc6","followers":"https://hub.somaton.com/followers/testc6","following":"https://hub.somaton.com/following/testc6","endpoints":{"sharedInbox":"https://hub.somaton.com/inbox"},"discoverable":false,"signature":{"@context":["https://www.w3.org/ns/activitystreams","https://w3id.org/security/v1"],"type":"RsaSignature2017","nonce":"8d6dea03f04cbb7faaf43958a4cf39a115ff1c61c7febaa6154c463eab9a42c8","creator":"https://hub.somaton.com/channel/testc6","created":"2021-10-13T18:21:48Z","signatureValue":"N4CJBO2K/8v7KI97REyJXaSYOlLWscuEDlODDnjNYD1fbVQFO3s2JtqPcN2lVJvNTlW5HUze+owaAYNcvZe3mNm1iz05Xru3s8yRA8bNCdKBuWd/3zb3/JQVkbSb09D2PloeuoKBQmPIn+dNiTyFR0jxLsxCXXTomGKigWPtTOUIt52Dv9MFJ3jRZmfoykT9bHrAIVCASHoiluhTkPAzc6pt0lSyZd0D3X4J1K4/sLXa8HRoooMFu2dHWfqV4tyLU9WzofAhvnYg9tEbKCH42DIAbwDfjAeC4qL8xkqAlYWLvXYVGH76cZLdp9Zuv1p3NHqaPEJ85MbuaUkfnU75Bx/Fcfoi0pEieWRdFvMx5b/UFwGbJd6iSAO1zRbGYTPEMPWHzh0AEAaLeyY+g3ZmpNu88ujrIr8iJ1U4EkjOBn8ooxA5LaI2fXDiYC2NwRiAbY+xVtgJgvHDi9tXCdvzjZWfU/cgiwF/cYMbsB2BCyPRd+XZhudfXSOysFC4WYnawhiRVevba9lQ6rEP4FMepOGq4ZOSGzxgw2xNIXpu0IkrxX5mEv/ahEhDy1KGRIFc0GnPJrv3kMVxJrZ7SF8PNAGqftQBLkqQR+SEygs3XB4cd2DQ2lPeiMd8+Xv+lBjtzZtZAM/Y4CZCOdV9DHXDGNSKKFDzzna4QcUzQ+KRc8w="}}"##,
        );
        assert!(result.is_ok());
    }

    /// `guppe-actor.json`
    #[test]
    fn test_actor_guppe() {
        let result = serde_json::from_str::<Actor>(
            r##"{
   "@context" : [
      "https://www.w3.org/ns/activitystreams",
      "https://w3id.org/security/v1"
   ],
   "followers" : "https://gup.pe/u/bernie2020/followers",
   "following" : "https://gup.pe/u/bernie2020/following",
   "icon" : {
      "mediaType" : "image/jpeg",
      "type" : "Image",
      "url" : "https://gup.pe/f/guppe.png"
   },
   "id" : "https://gup.pe/u/bernie2020",
   "inbox" : "https://gup.pe/u/bernie2020/inbox",
   "liked" : "https://gup.pe/u/bernie2020/liked",
   "name" : "Bernie2020 group",
   "outbox" : "https://gup.pe/u/bernie2020/outbox",
   "preferredUsername" : "Bernie2020",
   "publicKey" : {
      "id" : "https://gup.pe/u/bernie2020#main-key",
      "owner" : "https://gup.pe/u/bernie2020",
      "publicKeyPem" : "-----BEGIN PUBLIC KEY-----\nMIICIjANBgkqhkiG9w0BAQEFAAOCAg8AMIICCgKCAgEAw4J8nSrdWWxFaipgWDhR\nbTFzHUGoFy7Gjdc6gg9ZWGWDm9ZU5Ct0C/4o72dXSWdyLbQGYMbWVHLI1LHWKSiC\nVtwIYoccQBaxfi5bCxsahWhhSNPfK8tVlySHvBy73ir8KUZm93eAYh1iE9x+Dk63\nInmi7wzjsqHSlu1KxPGYcnyxs+xxhlTUSd5LsPfO1b9sHMW+X4rEky7OC90veCdD\nsoHU+nCmf+2zJSlOrU7DAzqB4Axc9oS9Q5RlT3yARJQMeu6JyjJJP9CMbpGFbUNT\n5Gsw0km1Rc1rR4tUoz8pLUYtliEUK+/0EmHi2EHAT1ueEfMoGGbCaX/mCoMmAwYJ\nwIGYXmKn2/ARIJpw2XPmrKWXqa2AndOQdb3l44Sl3ej2rC/JQmimGCn7tbfKEZyC\n6mMkOYTIeBtyW/wXFc1+GzJxtvA3C9HjilE+O/7gLHfCLP6FRIxg/9kOLhEj64Ed\n5HZ3sylvifXXubS/lLZr6sZW6d9ICoYLZpFw9AoF2zaYWpvJqBrWinnCJzvbMCYj\nfq/RAkcQYSxkDOHquiGgbRZHGAMKLnz5fMKJIzBtdQojYCUmB14OArW+ITUE9i2a\nPAJaXEGZ+BHYp/0ScFaXwp5LIgT1S+sPKxWJU//77wQfs25i7NZHSN/jtXVmsFS6\nLFVw49LcWAz3J2Im+A+uSd8CAwEAAQ==\n-----END PUBLIC KEY-----\n"
   },
   "summary" : "I'm a group about Bernie2020. Follow me to get all the group posts. Tag me to share with the group. Create other groups by searching for or tagging @yourGroupName@gup.pe",
   "type" : "Group"
}
"##,
        );
        assert!(result.is_ok());
    }

    /// `mastodon-announce.json`
    #[test]
    fn test_announce_mastodon() {
        let result = serde_json::from_str::<Announce>(
            r##"{
  "type": "Announce",
  "to": [
    "https://www.w3.org/ns/activitystreams#Public"
  ],
  "signature": {
    "type": "RsaSignature2017",
    "signatureValue": "T95DRE0eAligvMuRMkQA01lsoz2PKi4XXF+cyZ0BqbrO12p751TEWTyyRn5a+HH0e4kc77EUhQVXwMq80WAYDzHKVUTf2XBJPBa68vl0j6RXw3+HK4ef5hR4KWFNBU34yePS7S1fEmc1mTG4Yx926wtmZwDpEMTp1CXOeVEjCYzmdyHpepPPH2ZZettiacmPRSqBLPGWZoot7kH/SioIdnrMGY0I7b+rqkIdnnEcdhu9N1BKPEO9Sr+KmxgAUiidmNZlbBXX6gCxp8BiIdH4ABsIcwoDcGNkM5EmWunGW31LVjsEQXhH5c1Wly0ugYYPCg/0eHLNBOhKkY/teSM8Lg==",
    "creator": "http://mastodon.example.org/users/admin#main-key",
    "created": "2018-02-17T19:39:15Z"
  },
  "published": "2018-02-17T19:39:15Z",
  "object": "http://mastodon.example.org/@admin/99541947525187367",
  "id": "http://mastodon.example.org/users/admin/statuses/99542391527669785/activity",
  "cc": [
    "http://mastodon.example.org/users/admin",
    "http://mastodon.example.org/users/admin/followers"
  ],
  "atomUri": "http://mastodon.example.org/users/admin/statuses/99542391527669785/activity",
  "actor": "http://mastodon.example.org/users/admin",
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {
      "toot": "http://joinmastodon.org/ns#",
      "sensitive": "as:sensitive",
      "ostatus": "http://ostatus.org#",
      "movedTo": "as:movedTo",
      "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
      "inReplyToAtomUri": "ostatus:inReplyToAtomUri",
      "conversation": "ostatus:conversation",
      "atomUri": "ostatus:atomUri",
      "Hashtag": "as:Hashtag",
      "Emoji": "toot:Emoji"
    }
  ]
}
"##,
        );
        assert!(result.is_ok());
    }

    /// `mastodon-follow.json`
    #[test]
    fn test_follow_mastodon() {
        let result = serde_json::from_str::<Follow>(
            r##"{
  "type": "Follow",
  "signature": {
    "type": "RsaSignature2017",
    "signatureValue": "Kn1/UkAQGJVaXBfWLAHcnwHg8YMAUqlEaBuYLazAG+pz5hqivsyrBmPV186Xzr+B4ZLExA9+SnOoNx/GOz4hBm0kAmukNSILAsUd84tcJ2yT9zc1RKtembK4WiwOw7li0+maeDN0HaB6t+6eTqsCWmtiZpprhXD8V1GGT8yG7X24fQ9oFGn+ng7lasbcCC0988Y1eGqNe7KryxcPuQz57YkDapvtONzk8gyLTkZMV4De93MyRHq6GVjQVIgtiYabQAxrX6Q8C+4P/jQoqdWJHEe+MY5JKyNaT/hMPt2Md1ok9fZQBGHlErk22/zy8bSN19GdG09HmIysBUHRYpBLig==",
    "creator": "http://mastodon.example.org/users/admin#main-key",
    "created": "2018-02-17T13:29:31Z"
  },
  "object": "http://localtesting.pleroma.lol/users/lain",
  "nickname": "lain",
  "id": "http://mastodon.example.org/users/admin#follows/2",
  "actor": "http://mastodon.example.org/users/admin",
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {
      "toot": "http://joinmastodon.org/ns#",
      "sensitive": "as:sensitive",
      "ostatus": "http://ostatus.org#",
      "movedTo": "as:movedTo",
      "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
      "inReplyToAtomUri": "ostatus:inReplyToAtomUri",
      "conversation": "ostatus:conversation",
      "atomUri": "ostatus:atomUri",
      "Hashtag": "as:Hashtag",
      "Emoji": "toot:Emoji"
    }
  ]
}"##,
        );
        assert!(result.is_ok());
    }

    /// `hubzilla-follow-activity.json`
    #[test]
    fn test_follow_hubzilla() {
        let result = serde_json::from_str::<Follow>(
            r##"{
  "type": "Follow",
  "signature": {
    "type": "RsaSignature2017",
    "signatureValue": "Kn1/UkAQGJVaXBfWLAHcnwHg8YMAUqlEaBuYLazAG+pz5hqivsyrBmPV186Xzr+B4ZLExA9+SnOoNx/GOz4hBm0kAmukNSILAsUd84tcJ2yT9zc1RKtembK4WiwOw7li0+maeDN0HaB6t+6eTqsCWmtiZpprhXD8V1GGT8yG7X24fQ9oFGn+ng7lasbcCC0988Y1eGqNe7KryxcPuQz57YkDapvtONzk8gyLTkZMV4De93MyRHq6GVjQVIgtiYabQAxrX6Q8C+4P/jQoqdWJHEe+MY5JKyNaT/hMPt2Md1ok9fZQBGHlErk22/zy8bSN19GdG09HmIysBUHRYpBLig==",
    "creator": "https://hubzilla.example.org/channel/kaniini#main-key",
    "created": "2018-02-17T13:29:31Z"
  },
  "object": "https://localtesting.pleroma.lol/users/lain",
  "nickname": "lain",
  "id": "https://hubzilla.example.org/channel/kaniini#follows/2",
  "actor": {
    "id": "https://hubzilla.example.org/channel/kaniini"
  },
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {
      "toot": "http://joinmastodon.org/ns#",
      "sensitive": "as:sensitive",
      "ostatus": "http://ostatus.org#",
      "movedTo": "as:movedTo",
      "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
      "inReplyToAtomUri": "ostatus:inReplyToAtomUri",
      "conversation": "ostatus:conversation",
      "atomUri": "ostatus:atomUri",
      "Hashtag": "as:Hashtag",
      "Emoji": "toot:Emoji"
    }
  ]
}
"##,
        );
        assert!(result.is_ok());
    }

    /// `osada-follow-activity.json`
    #[test]
    fn test_follow_osada() {
        let result = serde_json::from_str::<Follow>(
            r##"{
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    "https://apfed.club/apschema/v1.4"
  ],
  "id": "https://apfed.club/follow/9",
  "type": "Follow",
  "actor": {
    "type": "Person",
    "id": "https://apfed.club/channel/indio",
    "preferredUsername": "indio",
    "name": "Indio",
    "updated": "2019-08-20T23:52:34Z",
    "icon": {
      "type": "Image",
      "mediaType": "image/jpeg",
      "updated": "2019-08-20T23:53:37Z",
      "url": "https://apfed.club/photo/profile/l/2",
      "height": 300,
      "width": 300
    },
    "url": "https://apfed.club/channel/indio",
    "inbox": "https://apfed.club/inbox/indio",
    "outbox": "https://apfed.club/outbox/indio",
    "followers": "https://apfed.club/followers/indio",
    "following": "https://apfed.club/following/indio",
    "endpoints": {
      "sharedInbox": "https://apfed.club/inbox"
    },
    "publicKey": {
      "id": "https://apfed.club/channel/indio",
      "owner": "https://apfed.club/channel/indio",
      "publicKeyPem": "-----BEGIN PUBLIC KEY-----\nMIICIjANBgkqhkiG9w0BAQEFAAOCAg8AMIICCgKCAgEA77TIR1VuSYFnmDRFGHHb\n4vaGdx9ranzRX4bfOKAqa++Ch5L4EqJpPy08RuM+NrYCYiYl4QQFDSSDXAEgb5g9\nC1TgWTfI7q/E0UBX2Vr0mU6X4i1ztv0tuQvegRjcSJ7l1AvoBs8Ip4MEJ3OPEQhB\ngJqAACB3Gnps4zi2I0yavkxUfGVKr6zKT3BxWh5hTpKC7Do+ChIrVZC2EwxND9K6\nsAnQHThcb5EQuvuzUQZKeS7IEOsd0JpZDmJjbfMGrAWE81pLIfEeeA2joCJiBBTO\nglDsW+juvZ+lWqJpMr2hMWpvfrFjJeUawNJCIzsLdVIZR+aKj5yy6yqoS8hkN9Ha\n1MljZpsXl+EmwcwAIqim1YeLwERCEAQ/JWbSt8pQTQbzZ6ibwQ4mchCxacrRbIVR\nnL59fWMBassJcbY0VwrTugm2SBsYbDjESd55UZV03Rwr8qseGTyi+hH8O7w2SIaY\nzjN6AdZiPmsh00YflzlCk8MSLOHMol1vqIUzXxU8CdXn9+KsuQdZGrTz0YKN/db4\naVwUGJatz2Tsvf7R1tJBjJfeQWOWbbn3pycLVH86LjZ83qngp9ZVnAveUnUqz0yS\nhe+buZ6UMsfGzbIYon2bKNlz6gYTH0YPcr+cLe+29drtt0GZiXha1agbpo4RB8zE\naNL2fucF5YT0yNpbd/5WoV0CAwEAAQ==\n-----END PUBLIC KEY-----\n"
    }
  },
  "object": "https://pleroma.site/users/kaniini",
  "to": [
    "https://pleroma.site/users/kaniini"
  ],
  "signature": {
    "@context": [
      "https://www.w3.org/ns/activitystreams",
      "https://w3id.org/security/v1"
    ],
    "type": "RsaSignature2017",
    "nonce": "52c035e0a9e81dce8b486159204e97c22637e91f75cdfad5378de91de68e9117",
    "creator": "https://apfed.club/channel/indio/public_key_pem",
    "created": "2019-08-22T03:38:02Z",
    "signatureValue": "oVliRCIqNIh6yUp851dYrF0y21aHp3Rz6VkIpW1pFMWfXuzExyWSfcELpyLseeRmsw5bUu9zJkH44B4G2LiJQKA9UoEQDjrDMZBmbeUpiQqq3DVUzkrBOI8bHZ7xyJ/CjSZcNHHh0MHhSKxswyxWMGi4zIqzkAZG3vRRgoPVHdjPm00sR3B8jBLw1cjoffv+KKeM/zEUpe13gqX9qHAWHHqZepxgSWmq+EKOkRvHUPBXiEJZfXzc5uW+vZ09F3WBYmaRoy8Y0e1P29fnRLqSy7EEINdrHaGclRqoUZyiawpkgy3lWWlynesV/HiLBR7EXT79eKstxf4wfTDaPKBCfTCsOWuMWHr7Genu37ew2/t7eiBGqCwwW12ylhml/OLHgNK3LOhmRABhtfpaFZSxfDVnlXfaLpY1xekVOj2oC0FpBtnoxVKLpIcyLw6dkfSil5ANd+hl59W/bpPA8KT90ii1fSNCo3+FcwQVx0YsPznJNA60XfFuVsme7zNcOst6393e1WriZxBanFpfB63zVQc9u1fjyfktx/yiUNxIlre+sz9OCc0AACn94iRhBYh4bbzdleUOTnM7lnD4Dj2FP+xeDIP8CA8wXUeq5+9kopSp2kAmlUEyFUdg4no7naIeu1SZnopfUg56PsVCp9JHiUK1SYAyWbdC+FbUECu5CvI="
  }
}
"##,
        );
        assert!(result.is_ok());
    }

    /// `mastodon-like.json`
    #[test]
    fn test_like_mastodon() {
        let result = serde_json::from_str::<Like>(
            r##"{
  "type": "Like",
  "signature": {
    "type": "RsaSignature2017",
    "signatureValue": "fdxMfQSMwbC6wP6sh6neS/vM5879K67yQkHTbiT5Npr5wAac0y6+o3Ij+41tN3rL6wfuGTosSBTHOtta6R4GCOOhCaCSLMZKypnp1VltCzLDoyrZELnYQIC8gpUXVmIycZbREk22qWUe/w7DAFaKK4UscBlHDzeDVcA0K3Se5Sluqi9/Zh+ldAnEzj/rSEPDjrtvf5wGNf3fHxbKSRKFt90JvKK6hS+vxKUhlRFDf6/SMETw+EhwJSNW4d10yMUakqUWsFv4Acq5LW7l+HpYMvlYY1FZhNde1+uonnCyuQDyvzkff8zwtEJmAXC4RivO/VVLa17SmqheJZfI8oluVg==",
    "creator": "http://mastodon.example.org/users/admin#main-key",
    "created": "2018-02-17T18:57:49Z"
  },
  "object": "http://localtesting.pleroma.lol/objects/eb92579d-3417-42a8-8652-2492c2d4f454",
  "nickname": "lain",
  "id": "http://mastodon.example.org/users/admin#likes/2",
  "actor": "http://mastodon.example.org/users/admin",
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {
      "toot": "http://joinmastodon.org/ns#",
      "sensitive": "as:sensitive",
      "ostatus": "http://ostatus.org#",
      "movedTo": "as:movedTo",
      "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
      "inReplyToAtomUri": "ostatus:inReplyToAtomUri",
      "conversation": "ostatus:conversation",
      "atomUri": "ostatus:atomUri",
      "Hashtag": "as:Hashtag",
      "Emoji": "toot:Emoji"
    }
  ]
}"##,
        );
        assert!(result.is_ok());
    }

    /// `misskey-like.json`
    #[test]
    fn test_like_misskey() {
        let result = serde_json::from_str::<Like>(
            r##"{
  "@context" : [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {"Hashtag" : "as:Hashtag"}
  ],
  "_misskey_reaction" : "pudding",
  "actor": "http://mastodon.example.org/users/admin",
  "cc" : ["https://testing.pleroma.lol/users/lain"],
  "id" : "https://misskey.xyz/75149198-2f45-46e4-930a-8b0538297075",
  "nickname" : "lain",
  "object" : "https://testing.pleroma.lol/objects/c331bbf7-2eb9-4801-a709-2a6103492a5a",
  "type" : "Like"
}
"##,
        );
        assert!(result.is_ok());
    }

    #[test]
    fn test_boost_follow_or_like_1() {
        let x = serde_json::from_str::<Announce>(
            r##"{
      "type": "Announce",
      "to": [
        "https://www.w3.org/ns/activitystreams#Public"
      ],
      "signature": {
        "type": "RsaSignature2017",
        "signatureValue": "T95DRE0eAligvMuRMkQA01lsoz2PKi4XXF+cyZ0BqbrO12p751TEWTyyRn5a+HH0e4kc77EUhQVXwMq80WAYDzHKVUTf2XBJPBa68vl0j6RXw3+HK4ef5hR4KWFNBU34yePS7S1fEmc1mTG4Yx926wtmZwDpEMTp1CXOeVEjCYzmdyHpepPPH2ZZettiacmPRSqBLPGWZoot7kH/SioIdnrMGY0I7b+rqkIdnnEcdhu9N1BKPEO9Sr+KmxgAUiidmNZlbBXX6gCxp8BiIdH4ABsIcwoDcGNkM5EmWunGW31LVjsEQXhH5c1Wly0ugYYPCg/0eHLNBOhKkY/teSM8Lg==",
        "creator": "http://mastodon.example.org/users/admin#main-key",
        "created": "2018-02-17T19:39:15Z"
      },
      "published": "2018-02-17T19:39:15Z",
      "object": "http://mastodon.example.org/@admin/99541947525187367",
      "id": "http://mastodon.example.org/users/admin/statuses/99542391527669785/activity",
      "cc": [
        "http://mastodon.example.org/users/admin",
        "http://mastodon.example.org/users/admin/followers"
      ],
      "atomUri": "http://mastodon.example.org/users/admin/statuses/99542391527669785/activity",
      "actor": "http://mastodon.example.org/users/admin",
      "@context": [
        "https://www.w3.org/ns/activitystreams",
        "https://w3id.org/security/v1",
        {
          "toot": "http://joinmastodon.org/ns#",
          "sensitive": "as:sensitive",
          "ostatus": "http://ostatus.org#",
          "movedTo": "as:movedTo",
          "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
          "inReplyToAtomUri": "ostatus:inReplyToAtomUri",
          "conversation": "ostatus:conversation",
          "atomUri": "ostatus:atomUri",
          "Hashtag": "as:Hashtag",
          "Emoji": "toot:Emoji"
        }
      ]
    }
    "##,
        );
        assert!(x.is_ok());
    }

    #[test]
    fn test_boost_follow_or_like_2() {
        let x = serde_json::from_str::<InboxPayload>(
            r##"{
  "type": "Follow",
  "signature": {
    "type": "RsaSignature2017",
    "signatureValue": "Kn1/UkAQGJVaXBfWLAHcnwHg8YMAUqlEaBuYLazAG+pz5hqivsyrBmPV186Xzr+B4ZLExA9+SnOoNx/GOz4hBm0kAmukNSILAsUd84tcJ2yT9zc1RKtembK4WiwOw7li0+maeDN0HaB6t+6eTqsCWmtiZpprhXD8V1GGT8yG7X24fQ9oFGn+ng7lasbcCC0988Y1eGqNe7KryxcPuQz57YkDapvtONzk8gyLTkZMV4De93MyRHq6GVjQVIgtiYabQAxrX6Q8C+4P/jQoqdWJHEe+MY5JKyNaT/hMPt2Md1ok9fZQBGHlErk22/zy8bSN19GdG09HmIysBUHRYpBLig==",
    "creator": "http://mastodon.example.org/users/admin#main-key",
    "created": "2018-02-17T13:29:31Z"
  },
  "object": "http://localtesting.pleroma.lol/users/lain",
  "nickname": "lain",
  "id": "http://mastodon.example.org/users/admin#follows/2",
  "actor": "http://mastodon.example.org/users/admin",
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {
      "toot": "http://joinmastodon.org/ns#",
      "sensitive": "as:sensitive",
      "ostatus": "http://ostatus.org#",
      "movedTo": "as:movedTo",
      "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
      "inReplyToAtomUri": "ostatus:inReplyToAtomUri",
      "conversation": "ostatus:conversation",
      "atomUri": "ostatus:atomUri",
      "Hashtag": "as:Hashtag",
      "Emoji": "toot:Emoji"
    }
  ]
}"##,
        );
        assert!(x.is_ok());
        assert!(matches!(
            x.unwrap(/* known good */),
            InboxPayload::Follow(_)
        ))
    }

    #[test]
    fn test_boost_follow_or_like_3() {
        let x = serde_json::from_str::<InboxPayload>(
            r##"{
  "type": "Like",
  "signature": {
    "type": "RsaSignature2017",
    "signatureValue": "fdxMfQSMwbC6wP6sh6neS/vM5879K67yQkHTbiT5Npr5wAac0y6+o3Ij+41tN3rL6wfuGTosSBTHOtta6R4GCOOhCaCSLMZKypnp1VltCzLDoyrZELnYQIC8gpUXVmIycZbREk22qWUe/w7DAFaKK4UscBlHDzeDVcA0K3Se5Sluqi9/Zh+ldAnEzj/rSEPDjrtvf5wGNf3fHxbKSRKFt90JvKK6hS+vxKUhlRFDf6/SMETw+EhwJSNW4d10yMUakqUWsFv4Acq5LW7l+HpYMvlYY1FZhNde1+uonnCyuQDyvzkff8zwtEJmAXC4RivO/VVLa17SmqheJZfI8oluVg==",
    "creator": "http://mastodon.example.org/users/admin#main-key",
    "created": "2018-02-17T18:57:49Z"
  },
  "object": "http://localtesting.pleroma.lol/objects/eb92579d-3417-42a8-8652-2492c2d4f454",
  "nickname": "lain",
  "id": "http://mastodon.example.org/users/admin#likes/2",
  "actor": "http://mastodon.example.org/users/admin",
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://w3id.org/security/v1",
    {
      "toot": "http://joinmastodon.org/ns#",
      "sensitive": "as:sensitive",
      "ostatus": "http://ostatus.org#",
      "movedTo": "as:movedTo",
      "manuallyApprovesFollowers": "as:manuallyApprovesFollowers",
      "inReplyToAtomUri": "ostatus:inReplyToAtomUri",
      "conversation": "ostatus:conversation",
      "atomUri": "ostatus:atomUri",
      "Hashtag": "as:Hashtag",
      "Emoji": "toot:Emoji"
    }
  ]
}"##,
        );
        assert!(x.is_ok());
        assert!(matches!(x.unwrap(/* known good */), InboxPayload::Like(_)))
    }

    #[test]
    fn test_bridgy_reply() {
        let x = serde_json::from_str::<Note>(
            r#"{
  "@context": [
    "https://www.w3.org/ns/activitystreams",
    "https://purl.archive.org/miscellany",
    {
      "quote": {
        "@id": "https://w3id.org/fep/044f#quote",
        "@type": "@id"
      }
    },
    {
      "_misskey_quote": "https://misskey-hub.net/ns#_misskey_quote"
    },
    {
      "automaticApproval": {
        "@id": "gts:automaticApproval",
        "@type": "@id"
      },
      "canQuote": {
        "@id": "gts:canQuote",
        "@type": "@id"
      },
      "gts": "https://gotosocial.org/ns#",
      "interactionPolicy": {
        "@id": "gts:interactionPolicy",
        "@type": "@id"
      }
    },
    {
      "quoteAuthorization": {
        "@id": "https://w3id.org/fep/044f#quoteAuthorization",
        "@type": "@id"
      }
    }
  ],
  "_misskey_quote": "https://bsky.brid.gy/convert/ap/at://did:plc:b3psimnw5xxta2n4h5qzxu55/app.bsky.feed.post/3mzin3pmulk26",
  "attachment": [
    {
      "href": "https://www.politico.com/news/2026/11/10/democrats-national-popular-vote-electoral-college-2028-wisconsin-michigan-pennsylvania-01158164",
      "name": "Democrats plot their course on national popular vote",
      "preview": {
        "image": {
          "$type": "blob",
          "mediaType": "image/jpeg",
          "ref": {
            "$link": "bafkreidxcaykkvxzpe4jnizvm7wdecsl6djwbhipgni7spe4vxd2svwxiy"
          },
          "size": 448947,
          "type": "Image"
        },
        "name": "Democrats plot their course on national popular vote",
        "summary": "Democrats have won unified control of enough swing states \\u2014 Pennsylvania, Wisconsin, and Michigan \\u2014 to sidestep the Electoral College. Will they back the effort?",
        "type": "Article"
      },
      "type": "Link"
    }
  ],
  "attributedTo": "https://bsky.brid.gy/ap/did:plc:b3psimnw5xxta2n4h5qzxu55",
  "content": "<p>National Popular Vote Compact update:<br /><br />AZ: Incoming Senate majority leader says Dems will take it up.<br /><br />MI: Incoming Senate majority leader is open to it. Governor didn’t comment.<br /><br />NV: Gov didn’t comment.<br /><br />PA: Gov says he’s “open” to it.<br /><br />WI: Gov didn’t say either way when asked. He backed it in 2019<span class=\"quote-inline\"><br><br>RE: <a href=\"https://bsky.app/profile/did:plc:b3psimnw5xxta2n4h5qzxu55/post/3mzin3pmulk26\">https://bsky.app/profile/did:plc:b3psimnw5xxta2n4h5qzxu55/post/3mzin3pmulk26</a></span><br><br><a title=\"Democrats plot their course on national popular vote\" href=\"https://www.politico.com/news/2026/11/10/democrats-national-popular-vote-electoral-college-2028-wisconsin-michigan-pennsylvania-01158164\">Democrats plot their course on...</a></p>",
  "contentMap": {
    "en": "<p>National Popular Vote Compact update:<br /><br />AZ: Incoming Senate majority leader says Dems will take it up.<br /><br />MI: Incoming Senate majority leader is open to it. Governor didn’t comment.<br /><br />NV: Gov didn’t comment.<br /><br />PA: Gov says he’s “open” to it.<br /><br />WI: Gov didn’t say either way when asked. He backed it in 2019<span class=\"quote-inline\"><br><br>RE: <a href=\"https://bsky.app/profile/did:plc:b3psimnw5xxta2n4h5qzxu55/post/3mzin3pmulk26\">https://bsky.app/profile/did:plc:b3psimnw5xxta2n4h5qzxu55/post/3mzin3pmulk26</a></span><br><br><a title=\"Democrats plot their course on national popular vote\" href=\"https://www.politico.com/news/2026/11/10/democrats-national-popular-vote-electoral-college-2028-wisconsin-michigan-pennsylvania-01158164\">Democrats plot their courseon...</a></p>"
  },
  "id": "https://bsky.brid.gy/convert/ap/at://did:plc:b3psimnw5xxta2n4h5qzxu55/app.bsky.feed.post/3mzxuva3rtc2g",
  "interactionPolicy": {
    "canQuote": {
      "automaticApproval": [
        "https://www.w3.org/ns/activitystreams#Public"
      ]
    }
  },
  "published": "2026-11-10T16:38:46.916Z",
  "quote": "https://bsky.brid.gy/convert/ap/at://did:plc:b3psimnw5xxta2n4h5qzxu55/app.bsky.feed.post/3mzin3pmulk26",
  "quoteAuthorization": "https://bsky.brid.gy/ap/did:plc:b3psimnw5xxta2n4h5qzxu55/stamp/quote/aHR0cHM6Ly9ic2t5LmJyaWQuZ3kvY29udmVydC9hcC9hdDovL2RpZDpwbGM6YjNwc2ltbnc1eHh0YTJuNGg1cXp4dTU1L2FwcC5ic2t5LmZlZWQucG9zdC8zbXppbjNwbXVsazI2/aHR0cHM6Ly9ic2t5LmJyaWQuZ3kvY29udmVydC9hcC9hdDovL2RpZDpwbGM6YjNwc2ltbnc1eHh0YTJuNGg1cXp4dTU1L2FwcC5ic2t5LmZlZWQucG9zdC8zbXp4dXZhM3J0YzJn",
  "quoteUrl": "https://bsky.brid.gy/convert/ap/at://did:plc:b3psimnw5xxta2n4h5qzxu55/app.bsky.feed.post/3mzin3pmulk26",
  "replies": "https://bsky.brid.gy/ap/replies/YXQ6Ly9kaWQ6cGxjOmIzcHNpbW53NXh4dGEybjRoNXF6eHU1NS9hcHAuYnNreS5mZWVkLnBvc3QvM216eHV2YTNydGMyZw==",
  "tag": [
    {
      "href": "https://bsky.brid.gy/convert/ap/at://did:plc:b3psimnw5xxta2n4h5qzxu55/app.bsky.feed.post/3mzin3pmulk26",
      "mediaType": "application/ld+json; profile=\"https://www.w3.org/ns/activitystreams\"",
      "name": "RE: https://bsky.app/profile/did:plc:b3psimnw5xxta2n4h5qzxu55/post/3mzin3pmulk26",
      "type": "Link"
    }
  ],
  "to": [
    "https://www.w3.org/ns/activitystreams#Public"
  ],
  "type": "Note",
  "url": [
    "https://bsky.brid.gy/r/https://bsky.app/profile/did:plc:b3psimnw5xxta2n4h5qzxu55/post/3mzxuva3rtc2g",
    {
      "rel": "canonical",
      "type": "Link"
    }
  ]
}"#,
        );
        // Truthfully, I edited the above JSON, to remove the following:
        //     "href": "at://did:plc:b3psimnw5xxta2n4h5qzxu55/app.bsky.feed.post/3mzxuva3rtc2g",
        // so we're still not parsing brid.gy Notes.
        assert!(x.is_ok(), "{x:#?}");
        assert!(matches!(known_good!(x).replies, Some(RepliesField::Iri(_))));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                  ActivityPub Entity Utilities                                  //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Core logic for sending ActivityPub requests; logic common to [ap_request] and [ap_request_no_rsp]
///
/// This is where we set the [Request] [Extension] that will trigger request signing as well as the
/// required headers.
async fn ap_request_core<B: ToJld, C>(
    client: &mut C,
    origin: &Origin,
    principal: Either<&User, &UserPrivateKey>,
    url: &Url,
    method: Method,
    context: Option<Context>,
    body: &B,
) -> Result<http::Response<Bytes>>
where
    C: tower::Service<http::Request<Bytes>, Response = http::Response<Bytes>> + Send,
    C::Error: std::error::Error + Send + Sync + 'static,
    C::Future: Send,
{
    let request = Request::builder()
        .method(method)
        .uri(url.as_str())
        .extension((principal.cloned(), origin.clone()))
        .header(http::header::ACCEPT, "application/activity+json")
        .header(http::header::CONTENT_TYPE, "application/activity+json")
        .body::<Bytes>(Jld::new(body, context)?.into())
        .context(BodySnafu)?;

    client
        .ready()
        .await
        .map_err(|e| Error::RequestReady {
            source: Box::new(e) as Box<dyn std::error::Error + Send + Sync + 'static>,
            backtrace: Backtrace::capture(),
        })?
        .call(request)
        .await
        .map_err(|e| Error::RequestCall {
            source: Box::new(e) as Box<dyn std::error::Error + Send + Sync + 'static>,
            backtrace: Backtrace::capture(),
        })
}

/// Send an ActivityPub request
///
/// Strongly-typed request function: the caller can invoke it in terms of the request payload and
/// the expected response. If the request carries no body, pass `&()`. If the response is expected
/// to carry no body, see [ap_request_no_response].
pub async fn ap_request<B: ToJld, R: serde::de::DeserializeOwned, C>(
    client: &mut C,
    origin: &Origin,
    principal: Either<&User, &UserPrivateKey>,
    url: &Url,
    method: Method,
    context: Option<Context>,
    body: &B,
) -> Result<R>
where
    C: tower::Service<http::Request<Bytes>, Response = http::Response<Bytes>> + Send,
    C::Error: std::error::Error + Send + Sync + 'static,
    C::Future: Send,
{
    let response = ap_request_core(client, origin, principal, url, method, context, body).await?;

    if !response.status().is_success() {
        let (parts, body) = response.into_parts();
        match parts.status {
            StatusCode::GONE | StatusCode::FORBIDDEN => {
                info!("response: {}", parts.status);
            }
            _ => {
                error!("{}", String::from_utf8_lossy(&body));
            }
        }

        return FailedApSnafu {
            rsp: http::Response::from_parts(parts, body),
        }
        .fail();
    }

    serde_json::from_slice::<R>(response.into_body().as_ref()).context(RspJsonSnafu)
}

/// Send an ActivityPub request where the response is expected to carry no body
///
/// Strongly-typed request function: the caller can invoke it in terms of the request payload and
/// the expected response. If the request carries no body, pass `&()`. If the response is expected
/// to carry a body, see [ap_request].
pub async fn ap_request_no_response<B: ToJld, C>(
    client: &mut C,
    origin: &Origin,
    principal: Either<&User, &UserPrivateKey>,
    url: &Url,
    method: Method,
    context: Option<Context>,
    body: &B,
) -> Result<()>
where
    C: tower::Service<http::Request<Bytes>, Response = http::Response<Bytes>> + Send,
    C::Error: std::error::Error + Send + Sync + 'static,
    C::Future: Send,
{
    let response = ap_request_core(client, origin, principal, url, method, context, body).await?;
    if !response.status().is_success() {
        return FailedApSnafu { rsp: response }.fail();
    }

    Ok(())
}

#[cfg(test)]
mod prototype {

    use std::time::Duration;

    use either::Either::Right;
    use governor::{Quota, RateLimiter};
    use indielinks_shared::{
        entities::generate_rsa_keypair,
        origin::{Host, Protocol, RegName},
    };
    use nonzero::nonzero;
    use wiremock::{
        matchers::{method, path},
        Mock, MockServer, ResponseTemplate,
    };

    use crate::{client::make_client, http::HostExtractor};

    use super::*;

    #[tokio::test]
    async fn test_ap_request() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/users/sp1ff"))
            .respond_with(ResponseTemplate::new(200).set_body_string(TEST_ACTOR_DOCUMENT))
            .expect(1)
            .mount(&mock_server)
            .await;
        Mock::given(method("POST"))
            .and(path("/users/sp1ff/inbox"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&mock_server)
            .await;

        let mut client = make_client(
            concat!(
                "ap_entities::prototype Client/",
                env!("CARGO_PKG_VERSION"),
                " +indielinks@pobox.com"
            ),
            true,
            HostExtractor,
            RateLimiter::keyed(Quota::per_second(nonzero!(16u32)))
                .use_middleware(tower_gcra::extractors::KeyedDashmapMiddleware::from([])),
            &Default::default(),
            Duration::from_secs(2),
        )
        .expect("Malformed client!?");
        let origin = (
            Protocol::Http,
            Host::RegName(RegName::new("localhost").unwrap()),
            1234,
        )
            .into();
        let (_, private_key) = generate_rsa_keypair().unwrap();
        let url =
            Url::parse(&format!("{}/users/sp1ff", &mock_server.uri())).expect("Malformed URL!?");

        let actor: Actor = ap_request(
            &mut client,
            &origin,
            Right(&private_key),
            &url,
            Method::GET,
            None,
            &(),
        )
        .await
        .unwrap();

        // Anything-- just make sure the call went through
        assert!(actor.preferred_username() == "sp1ff");

        let accept = Accept::new(
            ObjectField::Iri(Url::parse("https://indiemark.local/follows/1234").unwrap()),
            ActorField::Iri(url),
        );
        let url = Url::parse(&format!("{}/users/sp1ff/inbox", &mock_server.uri()))
            .expect("Malformed URL!?");
        let _: () = ap_request_no_response(
            &mut client,
            &origin,
            Right(&private_key),
            &url,
            Method::POST,
            None,
            &accept,
        )
        .await
        .unwrap();
    }
    static TEST_ACTOR_DOCUMENT: &str = r#"{
    "@context":[
        "https://www.w3.org/ns/activitystreams",
        "https://w3id.org/security/v1",
        {
            "manuallyApprovesFollowers":"as:manuallyApprovesFollowers",
            "toot":"http://joinmastodon.org/ns#",
            "featured":{
                "@id":"toot:featured",
                "@type":"@id"
            },
            "featuredTags":{
                "@id":"toot:featuredTags",
                "@type":"@id"
            },
            "alsoKnownAs":{
                "@id":"as:alsoKnownAs",
                "@type":"@id"
            },
            "movedTo":{
                "@id":"as:movedTo",
                "@type":"@id"
            },
            "schema":"http://schema.org#",
            "PropertyValue":"schema:PropertyValue",
            "value":"schema:value",
            "discoverable":"toot:discoverable",
            "suspended":"toot:suspended",
            "memorial":"toot:memorial",
            "indexable":"toot:indexable",
            "attributionDomains":{
                "@id":"toot:attributionDomains",
                "@type":"@id"
            },
            "focalPoint":{
                "@container":"@list",
                "@id":"toot:focalPoint"
            }
        }
    ],
    "id":"https://indieweb.social/users/sp1ff",
    "type":"Person",
    "following":"https://indieweb.social/users/sp1ff/following",
    "followers":"https://indieweb.social/users/sp1ff/followers",
    "inbox":"https://indieweb.social/users/sp1ff/inbox",
    "outbox":"https://indieweb.social/users/sp1ff/outbox",
    "featured":"https://indieweb.social/users/sp1ff/collections/featured",
    "featuredTags":"https://indieweb.social/users/sp1ff/collections/tags",
    "preferredUsername":"sp1ff",
    "name":"Michael",
    "summary":"<p>I hack in Rust, Idris, Rocq, Lisp &amp; C++. interests include the Indieweb, the Fediverse, Emacs &amp; type theory. <a href=\"https://www.unwoundstack.com\" target=\"_blank\" rel=\"nofollow noopener\" translate=\"no\"><span class=\"invisible\">https://www.</span><span class=\"\">unwoundstack.com</span><span class=\"invisible\"></span></a></p>",
    "url":"https://indieweb.social/@sp1ff",
    "manuallyApprovesFollowers":false,
    "discoverable":true,
    "indexable":false,
    "published":"2022-03-10T00:00:00Z",
    "memorial":false,
    "publicKey":{
        "id":"https://indieweb.social/users/sp1ff#main-key",
        "owner":"https://indieweb.social/users/sp1ff",
        "publicKeyPem":"-----BEGIN PUBLIC KEY----- MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvT9wAaYPOvFLUU0eqMlz RI0ze26hkCYcYdwF3+CM986TmOEUhdQCRAQi4GruqPe6AIK9H4OjftnVbJ8B6Bwc ocIkAM4H7uk2nafcH6lVMvA2LeRQ40gY72D8n+8k1a5bZAl36Dq95uUolKsX6xq/ MnDs3N23YdNEAtIoSWGYWJGLhc0hZ/j1rmowlSTzRanpC+JhUMrG6/av9OSSoc7Y lJkG38TrPP/zPmWAUN3YYFrNR9+KlthKkBiE+ixRxMEz6WUT8m9s8zNOXfY1AgWo OBt7VRgdJucWZKvh53QLkbFN5Q7lYEAENvt2ZCNPTmrDXmtJ631J6+V8sVmR4mzf cwIDAQAB -----END PUBLIC KEY----- "
    },
    "tag":[
    ],
    "attachment":[
    ],
    "endpoints":{
        "sharedInbox":"https://indieweb.social/inbox"
    },
    "icon":{
        "type":"Image",
        "mediaType":"image/jpeg",
        "url":"https://cdn.masto.host/indiewebsocial/accounts/avatars/107/934/171/185/300/184/original/3c61e964400b8d4e.jpg"
    },
    "image":{
        "type":"Image",
        "mediaType":"image/jpeg",
        "url":"https://cdn.masto.host/indiewebsocial/accounts/headers/107/934/171/185/300/184/original/8c2ab41be165ea81.jpeg"
    }
}"#;
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           Webfinger                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Link Relation Type
///
/// This is a trivial subset of the lengthy list of [registered] link relation types, hopefully
/// sufficient for indielinks. Later, we'll want:
///
/// - `http://webfinger.net/rel/profile-page`
/// - `http://webfinger.net/rel/avatar`
///
/// [registered]: https://www.iana.org/assignments/link-relations/link-relations.xhtml
#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
// Can't make this `Copy`, since `Url` isn't.
pub enum LinkRelation {
    #[serde(rename = "self")]
    Myself,
    #[serde(rename = "canonical")]
    Canonical,
    #[serde(rename = "http://webfinger.net/rel/profile-page")]
    ProfilePage,
    #[serde(rename = "http://webfinger.net/rel/avatar")]
    Avatar,
    #[serde(untagged)] // must appear last in the enum
    Url(Url),
}

#[cfg(test)]
mod test_link_relation {

    use super::*;

    #[test]
    fn test_serde() {
        assert_eq!(
            r#""self""#,
            serde_json::to_string(&LinkRelation::Myself).expect("Should serialize")
        );
        assert_eq!(
            r#""http://webfinger.net/rel/profile-page""#,
            serde_json::to_string(&LinkRelation::ProfilePage).expect("Should serialize")
        );

        assert_eq!(
            LinkRelation::ProfilePage,
            serde_json::from_str(r#""http://webfinger.net/rel/profile-page""#)
                .expect("Should deserialize")
        );
        assert_eq!(
            LinkRelation::Url(
                "http://ostatus.org/schema/1.0/subscribe"
                    .parse::<Url>()
                    .expect("Should parse")
            ),
            serde_json::from_str(r#""http://ostatus.org/schema/1.0/subscribe""#)
                .expect("Should deserialize")
        );
    }
}

/// Media Type
///
/// This is a trivial subset of the (extremely length) [registered] media types, hopefully
/// sufficient for indielinks.
///
/// [registered]: https://www.iana.org/assignments/media-types/media-types.xhtml
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum MediaType {
    #[serde(rename = "application/activity+json")]
    ActivityPub,
    #[serde(rename = "text/html")]
    Html,
    #[serde(rename = "image/jpeg")]
    Jpeg,
    #[serde(rename = "image/png")]
    Png,
    Link,
}

/// "Link" type as defined in RFC [7033]: Webfinger
///
/// [7033]: https://www.rfc-editor.org/info/rfc7033/
///
/// Characteristically, the type is so loosely specified as to be difficult to code against. Per the
/// RFC, the link object "can have the following members:
///
/// - rel
/// - type
/// - href
/// - titles
/// - properties"
///
/// ...of which only `rel` is required. In the wild, federated apps add their own attributes, as
/// well, making it unwise to attach a `#[serde(deny_unknown_fields)]` attribute.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Link {
    rel: LinkRelation,
    #[serde(skip_serializing_if = "Option::is_none")]
    r#type: Option<MediaType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    href: Option<Url>,
    #[serde(skip_serializing_if = "Option::is_none")]
    template: Option<Url>,
}

impl Link {
    /// Create a "self" [Link] from a [User]
    fn from_user(user: &User, origin: &Origin) -> Result<Self> {
        Ok(Link {
            rel: LinkRelation::Myself,
            r#type: Some(MediaType::ActivityPub),
            href: Some(make_user_id(user.username(), origin).context(UserIdSnafu {
                name: user.username().to_string(),
            })?),
            template: None,
        })
    }
    /// Create a "self" [Link] for the instance actor
    fn from_instance_actor(origin: &Origin) -> Result<Self> {
        Ok(Link {
            rel: LinkRelation::Myself,
            r#type: Some(MediaType::ActivityPub),
            href: Some(Url::parse(&format!("{origin}/actor")).context(UrlParseSnafu)?),
            template: None,
        })
    }
    pub fn href(&self) -> Option<&Url> {
        self.href.as_ref()
    }
    pub fn is_rel(&self) -> bool {
        matches!(self.rel, LinkRelation::Myself)
    }
    pub fn is_activity_pub(&self) -> bool {
        matches!(self.r#type, Some(MediaType::ActivityPub))
    }
}

#[cfg(test)]
mod test_links {

    use super::*;

    const JSON: &str = r#"[
  {
    "rel": "http://webfinger.net/rel/profile-page",
    "type": "text/html",
    "href": "https://indieweb.social/@sp1ff"
  },
  {
    "rel": "self",
    "type": "application/activity+json",
    "href": "https://indieweb.social/users/sp1ff"
  },
  {
    "rel": "http://ostatus.org/schema/1.0/subscribe",
    "template": "https://indieweb.social/authorize_interaction?uri={uri}"
  },
  {
    "rel": "https://w3id.org/fep/3b86/Create",
    "template": "https://indieweb.social/share?text={content}"
  },
  {
    "rel": "https://w3id.org/fep/3b86/Object",
    "template": "https://indieweb.social/authorize_interaction?uri={object}"
  },
  {
    "rel": "http://webfinger.net/rel/avatar",
    "type": "image/jpeg",
    "href": "https://cdn.masto.host/indiewebsocial/accounts/avatars/107/934/171/185/300/184/original/3c61e964400b8d4e.jpg"
  }
]"#;

    #[test]
    fn test_links_serde() {
        assert_eq!(
            serde_json::from_str::<Vec<Link>>(JSON).expect("JSON should parse"),
            vec![
                Link {
                    rel: LinkRelation::ProfilePage,
                    r#type: Some(MediaType::Html),
                    href: Some(known_good!(Url::parse("https://indieweb.social/@sp1ff"))),
                    template: None,
                },
                Link {
                    rel: LinkRelation::Myself,
                    r#type: Some(MediaType::ActivityPub),
                    href: Some(known_good!(Url::parse(
                        "https://indieweb.social/users/sp1ff"
                    ))),
                    template: None,
                },
                Link {
                    rel: LinkRelation::Url(known_good!(Url::parse(
                        "http://ostatus.org/schema/1.0/subscribe"
                    ))),
                    r#type: None,
                    href: None,
                    template: Some(known_good!(Url::parse(
                        "https://indieweb.social/authorize_interaction?uri={uri}"
                    ))),
                },
                Link {
                    rel: LinkRelation::Url(known_good!(Url::parse(
                        "https://w3id.org/fep/3b86/Create"
                    ))),
                    r#type: None,
                    href: None,
                    template: Some(known_good!(Url::parse(
                        "https://indieweb.social/share?text={content}"
                    ))),
                },
                Link {
                    rel: LinkRelation::Url(known_good!(Url::parse(
                        "https://w3id.org/fep/3b86/Object"
                    ))),
                    r#type: None,
                    href: None,
                    template: Some(known_good!(Url::parse(
                        "https://indieweb.social/authorize_interaction?uri={object}"
                    ))),
                },
                Link {
                    rel: LinkRelation::Avatar,
                    r#type: Some(MediaType::Jpeg),
                    href: Some(known_good!(Url::parse("https://cdn.masto.host/indiewebsocial/accounts/avatars/107/934/171/185/300/184/original/3c61e964400b8d4e.jpg"))),
                    template: None,
                }
            ]
        );
    }
}

/// Webfinger response body
///
/// According to the Webfinger [RFC], the response shall be in the form of a [JRD]-- a JSON Resource
/// Descriptor. A JRD is "a JSON object that comprises the following name/value pairs:
///
/// - subject
/// - aliases
/// - properties
/// - links"
///
/// [RFC]: https://www.rfc-editor.org/rfc/rfc7033
/// [JRD]: https://www.rfc-editor.org/rfc/rfc7033#page-11
///
/// A [WebfingerResponse] is a struct that, when serialized to JSON, may be used as the response
/// body to a Webfinger request.
///
/// For now, the implementation is quite simple; it will return a response of the following form:
///
/// ```text
/// {
///   "subject": "<username>@<domain>",
///   "aliases": [
///     "https://<domain>/@<username>",
///     "https://<domain>/users/<username>",
///   ],
///   "links": [
///      {
///        "rel": "self",
///        "type": "application/activity+json",
///        "href": "https://<domain>/users/<username>"
///      }
///    ]
/// }
/// ```
///
/// We can expect a follow-up request to "https://domain/~username" to retrieve the user's
/// ActivityPub profile.
#[derive(Deserialize, Serialize)]
pub struct WebfingerResponse {
    subject: Account,
    aliases: Vec<Url>,
    links: Vec<Link>,
}

impl WebfingerResponse {
    pub fn new(user: &User, acct: &Account, origin: &Origin) -> Result<WebfingerResponse> {
        Ok(WebfingerResponse {
            links: vec![Link::from_user(user, origin)?],
            aliases: vec![
                Url::parse(&format!("{}/@{}", origin, user.username())).context(UrlParseSnafu)?,
                make_user_id(user.username(), origin).context(UserIdSnafu {
                    name: user.username().to_string(),
                })?,
            ],
            subject: acct.clone(),
        })
    }
    pub fn instance_actor(acct: &Account, origin: &Origin) -> Result<WebfingerResponse> {
        Ok(WebfingerResponse {
            links: vec![Link::from_instance_actor(origin)?],
            aliases: vec![],
            subject: acct.clone(),
        })
    }
    pub fn links(&self) -> impl Iterator<Item = &Link> {
        self.links.iter()
    }
}

impl axum::response::IntoResponse for WebfingerResponse {
    fn into_response(self) -> axum::response::Response {
        Json(self).into_response()
    }
}

#[cfg(test)]
mod test_webfinger {

    use super::*;

    const TERRANCE_TAO: &str = r#"{
  "subject": "acct:tao@mathstodon.xyz",
  "aliases": [
    "https://mathstodon.xyz/@tao",
    "https://mathstodon.xyz/users/tao"
  ],
  "links": [
    {
      "rel": "http://webfinger.net/rel/profile-page",
      "type": "text/html",
      "href": "https://mathstodon.xyz/@tao"
    },
    {
      "rel": "self",
      "type": "application/activity+json",
      "href": "https://mathstodon.xyz/users/tao"
    },
    {
      "rel": "http://ostatus.org/schema/1.0/subscribe",
      "template": "https://mathstodon.xyz/authorize_interaction?uri={uri}"
    },
    {
      "rel": "https://w3id.org/fep/3b86/Create",
      "template": "https://mathstodon.xyz/share?text={content}"
    },
    {
      "rel": "https://w3id.org/fep/3b86/Object",
      "template": "https://mathstodon.xyz/authorize_interaction?uri={object}"
    },
    {
      "rel": "http://webfinger.net/rel/avatar",
      "type": "image/jpeg",
      "href": "https://media.mathstodon.xyz/accounts/avatars/109/378/244/433/513/115/original/e7134404c3103f9a.jpg"
    }
  ]
}"#;

    const FEDIFOLLOWS: &str = r#"{
  "subject": "acct:FediFollows@social.growyourown.services",
  "aliases": [
    "https://social.growyourown.services/@FediFollows",
    "https://social.growyourown.services/users/FediFollows"
  ],
  "links": [
    {
      "rel": "http://webfinger.net/rel/profile-page",
      "type": "text/html",
      "href": "https://social.growyourown.services/@FediFollows"
    },
    {
      "rel": "self",
      "type": "application/activity+json",
      "href": "https://social.growyourown.services/users/FediFollows"
    },
    {
      "rel": "http://ostatus.org/schema/1.0/subscribe",
      "template": "https://social.growyourown.services/authorize_interaction?uri={uri}"
    },
    {
      "rel": "https://w3id.org/fep/3b86/Create",
      "template": "https://social.growyourown.services/share?text={content}"
    },
    {
      "rel": "https://w3id.org/fep/3b86/Object",
      "template": "https://social.growyourown.services/authorize_interaction?uri={object}"
    },
    {
      "rel": "http://webfinger.net/rel/avatar",
      "type": "image/png",
      "href": "https://cdn.masto.host/socialgrowyourownservices/accounts/avatars/109/388/902/209/559/557/original/90136a35ebc09770.png"
    }
  ]
}"#;

    const MASTODON: &str = r#"{
  "subject": "acct:Mastodon@mastodon.social",
  "aliases": [
    "https://mastodon.social/@Mastodon",
    "https://mastodon.social/users/Mastodon"
  ],
  "links": [
    {
      "rel": "http://webfinger.net/rel/profile-page",
      "type": "text/html",
      "href": "https://mastodon.social/@Mastodon"
    },
    {
      "rel": "self",
      "type": "application/activity+json",
      "href": "https://mastodon.social/users/Mastodon"
    },
    {
      "rel": "http://ostatus.org/schema/1.0/subscribe",
      "template": "https://mastodon.social/authorize_interaction?uri={uri}"
    },
    {
      "rel": "https://w3id.org/fep/3b86/Create",
      "template": "https://mastodon.social/share?text={content}"
    },
    {
      "rel": "https://w3id.org/fep/3b86/Object",
      "template": "https://mastodon.social/authorize_interaction?uri={object}"
    },
    {
      "rel": "http://webfinger.net/rel/avatar",
      "type": "image/png",
      "href": "https://files.mastodon.social/accounts/avatars/000/013/179/original/b4ceb19c9c54ec7e.png"
    }
  ]
}"#;

    const CLASSICWEB: &str = r#"{
  "subject": "acct:classicweb@indieweb.social",
  "aliases": [
    "https://indieweb.social/@classicweb",
    "https://indieweb.social/users/classicweb"
  ],
  "links": [
    {
      "rel": "http://webfinger.net/rel/profile-page",
      "type": "text/html",
      "href": "https://indieweb.social/@classicweb"
    },
    {
      "rel": "self",
      "type": "application/activity+json",
      "href": "https://indieweb.social/users/classicweb"
    },
    {
      "rel": "http://ostatus.org/schema/1.0/subscribe",
      "template": "https://indieweb.social/authorize_interaction?uri={uri}"
    },
    {
      "rel": "https://w3id.org/fep/3b86/Create",
      "template": "https://indieweb.social/share?text={content}"
    },
    {
      "rel": "https://w3id.org/fep/3b86/Object",
      "template": "https://indieweb.social/authorize_interaction?uri={object}"
    },
    {
      "rel": "http://webfinger.net/rel/avatar",
      "type": "image/png",
      "href": "https://cdn.masto.host/indiewebsocial/accounts/avatars/114/200/099/041/329/193/original/39718a489648f3bd.png"
    }
  ]
}"#;

    #[test]
    fn test_webfinger_responses() {
        // Just test that the responses deserialize, for now.
        assert!(serde_json::from_str::<WebfingerResponse>(TERRANCE_TAO).is_ok());
        assert!(serde_json::from_str::<WebfingerResponse>(FEDIFOLLOWS).is_ok());
        assert!(serde_json::from_str::<WebfingerResponse>(MASTODON).is_ok());
        assert!(serde_json::from_str::<WebfingerResponse>(CLASSICWEB).is_ok());
    }
}
