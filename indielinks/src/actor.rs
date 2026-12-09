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

//! # ActivityPub endpoints
//!
//! This module implements per-user actor endpoints, along with their inboxes, outboxes & so forth.
//! It also implements the instance shared inbox.
//!
//! ## Authentication
//!
//! The W3C ActivityPub authorization [primer] acknowledges that the spec is largely silent on the
//! the matter, but claims that the "community has converged on some common practices". As usual,
//! with ActivityPub, a lot of the work is deploying and seeing what one's peers do in the wild.
//!
//! It's long been convention that server-to-server `POST`s (to the shared inbox, for instance) need
//! to be authenticated via signature. I recall reading, but can't locate now, verbiage to the
//! effect that `GET`s, being read-only, were generally unauthenticated. However, the Fediverse
//! seems to be moving to authenticating even them.
//!
//! [primer]: https://www.w3.org/wiki/ActivityPub/Primer/Authentication_Authorization
//!
//! I suppose this will wind-up becomging configurable, but for now, I want to categorize the
//! endpoints served in this module into a few buckets:
//!
//! - completely unauthenticated: fetching a user's RSS feed, e.g.
//! - require an ActivityPub signature: this is generally integral to the handler's logic--
//!   it would be difficult if not impossible to handle a `POST` to the shared inbox
//!   without knowledge of the signing actor, for instance
//! - generally unauthenticated, but if a signature is present it will be validated
//!
//! For now, I'm going to lean toward the permissive.

use std::{ops::Deref, result::Result as StdResult, sync::Arc};

use async_trait::async_trait;
use axum::{
    extract::{self, State},
    http::{header::CONTENT_TYPE, StatusCode},
    middleware,
    response::IntoResponse,
    routing::{get, post},
    Extension, Json, Router,
};
use axum_accept::AcceptExtractor;
use axum_extra::extract::Query;
use bytes::Bytes;
use either::Either::{self, Left, Right};
use futures::{future, stream::iter, StreamExt, TryStreamExt};
use http::{HeaderName, HeaderValue, Method};
use itertools::Itertools;
use nonzero::nonzero;
use picky::http::HttpSignature;
use serde::{Deserialize, Serialize};
use snafu::{Backtrace, IntoError, OptionExt, Report, ResultExt, Snafu};
use tap::Pipe;
use tokio::sync::Mutex;
use tower_http::set_header::SetResponseHeaderLayer;
use tracing::{debug, error, info, warn};
use tracing_log_error::log_error;
use url::Url;
use uuid::Uuid;

use indielinks_shared::{
    api::{FeedRequest, PostRepliesRequest, UserOutboxRequest},
    entities::{PostId, StorUrl, UserPrivateKey, Username},
    mk_cors,
    origin::Origin,
};

use crate::{
    activity_pub::{derive_visibility, resolve_recipients},
    ap_entities::{
        self, ap_request_no_response, make_user_followers, make_user_following,
        username_and_postid_from_url, Accept, Actor, Announce, AnnounceCreateOrDelete, Create,
        Follow, InboxPayload, InstanceActor, Item, Jld, Like, Recipient, Share, ToJld, Undo,
    },
    ap_resolution::ApResolver,
    app_logic::{handle_outbox_or_redirect, OutboxResponse, RepliesResponse},
    authn::{self, check_sha_256_content_digest},
    background_tasks::{self, BackgroundTask, BackgroundTasks, Context, Sender, TaggedTask, Task},
    define_metric,
    entities::{
        Follower, Following, InReply, IncomingLike, IncomingReply, LikeId, LikeReplyShare, User,
    },
    home_timeline::HomeTimelines,
    http::{feed_from_posts, parse_tag_parameter, ErrorResponseBody},
    indielinks::Indielinks,
    storage::{self, get_note, user_for_username, Backend as StorageBackend, DateRange},
    util::UpToThree,
};

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       module Error type                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum Error {
    #[snafu(display("Failed to send an Accept: {source}"))]
    Accept { source: reqwest::Error },
    #[snafu(display("Failed to form an Accept response: {source}"))]
    AcceptResponse { source: crate::ap_entities::Error },
    #[snafu(display("Failed to lookup the Accept header: {source}"))]
    AcceptLookup { source: crate::http::Error },
    #[snafu(display("Our Accept response was rejected by the server"))]
    AcceptRejected,
    #[snafu(display("Failed to produce an AP Actor: {source}"))]
    Actor { source: ap_entities::Error },
    #[snafu(display("Actor {id} cannot be a base for an URL"))]
    ActorCannotBeABase { id: Box<Url>, backtrace: Backtrace },
    #[snafu(display(
        "While attempting to fetch a public key for signature validation, we \
                     received a 410 Gone"
    ))]
    ActorIsGone {
        request: Box<http::request::Request<Bytes>>,
        backtrace: Backtrace,
    },
    #[snafu(display(
        "An AP request was signed by {bearer}, but the payload indicated an actor of {payload}"
    ))]
    ActorMismatch {
        bearer: Box<Url>,
        payload: Box<Url>,
        backtrace: Backtrace,
    },
    #[snafu(display("/posts/all failed; {source}"))]
    AllPosts { source: storage::Error },
    #[snafu(display("Failed to create an ActivityPub ID: {source}"))]
    ApId { source: crate::ap_entities::Error },
    #[snafu(display("ActivityPub resolution error {source}"))]
    ApResolution {
        #[snafu(source(from(crate::ap_resolution::Error, Box::new)))]
        source: Box<crate::ap_resolution::Error>,
    },
    #[snafu(display("at most one Signature header expected"))]
    AtMostOneSignature { backtrace: Backtrace },
    #[snafu(display("{url} could not be parsed as an in-reply-to"))]
    BadInReplyTo {
        url: Box<Url>,
        #[snafu(source(from(crate::ap_entities::Error, Box::new)))]
        source: Box<crate::ap_entities::Error>,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to parse the key ID as an URL: {source}"))]
    BadKeyId {
        source: url::ParseError,
        backtrace: Backtrace,
    },
    #[snafu(display("{url} could not be parsed as an object"))]
    BadObject {
        url: Box<Url>,
        #[snafu(source(from(crate::ap_entities::Error, Box::new)))]
        source: Box<crate::ap_entities::Error>,
    },
    #[snafu(display("Couldn't parse {url} as a Post ID: {source}"))]
    BadPost {
        url: Box<Url>,
        #[snafu(source(from(crate::ap_entities::Error, Box::new)))]
        source: Box<crate::ap_entities::Error>,
    },
    #[snafu(display("Signature validation failure: {source}"))]
    BadSignature {
        source: picky::http::http_signature::HttpSignatureError,
        backtrace: Backtrace,
    },
    #[snafu(display("{username} is not a legit user and hence can't be used to sign requests"))]
    BadSigningUser { username: Username },
    #[snafu(display("Failed to enforce items 2 and/or 3 in Cavage et al section 2.3: {source}"))]
    Cavage2323 { source: crate::authn::Error },
    #[snafu(display("Mismatch in the content digest: {source}"))]
    ContentDigest { source: crate::authn::Error },
    #[snafu(display("failed to form the feed"))]
    Feed {
        #[snafu(source(from(crate::http::Error, Box::new)))]
        source: Box<crate::http::Error>,
        backtrace: Backtrace,
    },
    #[snafu(display("failed to serialize the feed"))]
    FeedWrite {
        source: atom_syndication::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("While serving /following, failed to obtain a stream: {source}"))]
    FollowGetStream { source: storage::Error },
    #[snafu(display("While computing following, our stream yielded: {source}"))]
    FollowStream { source: storage::Error },
    #[snafu(display("failed to create a '/followers' url for {id}"))]
    Followers {
        id: Url,
        #[snafu(source(from(crate::ap_entities::Error, Box::new)))]
        source: Box<crate::ap_entities::Error>,
    },
    #[snafu(display("While serving /followers, failed to obtain a stream: {source}"))]
    FollowersGetStream { source: storage::Error },
    #[snafu(display("While computing followers, our stream yielded: {source}"))]
    FollowersStream { source: storage::Error },
    #[snafu(display("While fetching post {id}, {source}"))]
    GetPost {
        id: Uuid,
        source: crate::storage::Error,
    },
    #[snafu(display("{id} does not name a post, reply or share"))]
    IdIsInvalid { id: Uuid, backtrace: Backtrace },
    #[snafu(display("{id} names a Like"))]
    IdIsLike { id: LikeId, backtrace: Backtrace },
    #[snafu(display("Failed to create the instance actor: {source}"))]
    InstanceActor { source: crate::ap_entities::Error },
    #[snafu(display("Failed to append a query parameter to an URL: {source}"))]
    Join {
        source: url::ParseError,
        backtrace: Backtrace,
    },
    #[snafu(display("Error converting to JLD: {source}"))]
    Jrd { source: crate::ap_entities::Error },
    #[snafu(display("Failed to form Key ID: {source}"))]
    KeyId { source: crate::ap_entities::Error },
    #[snafu(display(
        "The Actor ID parsed from the request signature ({signature}) doesn't match that in the request body ({request})"
    ))]
    MismatchedActorId {
        signature: String,
        request: String,
        backtrace: Backtrace,
    },
    #[snafu(display("An in-reply-to field was expected, but not found"))]
    NoInReplyTo { backtrace: Backtrace },
    #[snafu(display("No more than three tags may be given"))]
    NoMoreThanThreeTags {
        source: crate::util::NoMoreThanThree,
        backtrace: Backtrace,
    },
    #[snafu(display("No user named {username}"))]
    NoUser {
        username: Username,
        backtrace: Backtrace,
    },
    #[snafu(display("Signature header value not UTF-8: {source}"))]
    NonUtf8Signature {
        source: http::header::ToStrError,
        backtrace: Backtrace,
    },
    #[snafu(display("A Note was expected in the `object` field: {source}"))]
    NotNote {
        #[snafu(source(from(ap_entities::Error, Box::new)))]
        source: Box<ap_entities::Error>,
        backtrace: Backtrace,
    },
    #[snafu(display("Exactly one Signature header expected"))]
    OneSignature { backtrace: Backtrace },
    #[snafu(display("While operating on a user outbox, {source}"))]
    Outbox {
        #[snafu(source(from(crate::app_logic::Error, Box::new)))]
        source: Box<crate::app_logic::Error>,
    },
    #[snafu(display("While collecting post replies, {source}"))]
    PostReplies {
        #[snafu(source(from(crate::app_logic::Error, Box::new)))]
        source: Box<crate::app_logic::Error>,
    },
    #[snafu(display("No post {postid} for user {requested_username}"))]
    PostUserMismatch {
        postid: Uuid,
        requested_username: Username,
        actual_username: Username,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to obtain an Actor public key: {source}"))]
    PublicKey { source: ap_entities::Error },
    #[snafu(display("Failed to obtain the instance actor's public key in PEM format: {source}"))]
    PublicKeyPem {
        source: indielinks_shared::entities::Error,
    },
    #[snafu(display("Failed to resolve recipients {recipients:?}: {source}"))]
    Recipients {
        recipients: Vec<Recipient>,
        #[snafu(source(from(crate::activity_pub::Error, Box::new)))]
        source: Box<crate::activity_pub::Error>,
    },
    #[snafu(display("Failed to buld an http request: {source}"))]
    Request { source: crate::ap_entities::Error },
    #[snafu(display("possible request forgery: request was signed by {}, but that resolves to {}",
                    key_id.as_str(), actor_id.as_str()))]
    RequestForgery {
        key_id: Box<Url>,
        actor_id: Box<Url>,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to resolve a key ID to an Actor: {source}"))]
    ResolveKeyId {
        #[snafu(source(from(crate::ap_resolution::Error, Box::new)))]
        source: Box<crate::ap_resolution::Error>,
    },
    #[snafu(display("Couldn't parse the signature string: {source}"))]
    SignatureParse {
        source: picky::http::http_signature::HttpSignatureError,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to sign an outgoing request: {source}"))]
    Signing { source: crate::authn::Error },
    #[snafu(display("Storage backend error: {source}"))]
    Storage { source: storage::Error },
    #[snafu(display("failed to parse {parameter:?} as a tags parameter"))]
    TagParameter {
        parameter: Option<String>,
        source: crate::http::Error,
    },
    #[snafu(display("Failed to send a background task: {source}"))]
    TaskSend {
        #[snafu(source(from(crate::background_tasks::Error, Box::new)))]
        source: Box<crate::background_tasks::Error>,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to read the request body as bytes: {source}"))]
    ToBytes {
        source: axum::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to lookup username {username}"))]
    User {
        username: Username,
        source: crate::storage::Error,
    },
    #[snafu(display("Failed to determine visibility: {source}"))]
    Visibility {
        #[snafu(source(from(crate::activity_pub::Error, Box::new)))]
        source: Box<crate::activity_pub::Error>,
        backtrace: Backtrace,
    },
}

impl Error {
    /// Convert this error into an HTTP status code & message suitable for the response body
    pub fn as_status_and_msg(&self) -> (StatusCode, String) {
        match self {
            Error::Accept { .. } => (StatusCode::BAD_GATEWAY, format!("{self}")),
            Error::AcceptLookup { source } => (
                StatusCode::BAD_REQUEST,
                format!("Unsupported Accept header value: {source}"),
            ),
            Error::AcceptResponse { .. } => (StatusCode::BAD_GATEWAY, format!("{self}")),
            Error::Actor { .. } => (StatusCode::INTERNAL_SERVER_ERROR, format!("{self}")),
            Error::ApResolution { .. } => (StatusCode::INTERNAL_SERVER_ERROR, format!("{self}")),
            Error::BadKeyId { .. } => (StatusCode::BAD_REQUEST, format!("{self}")),
            Error::BadSignature { .. } => (StatusCode::UNAUTHORIZED, format!("{self}")),
            Error::Cavage2323 { .. } => (StatusCode::UNAUTHORIZED, format!("{self}")),
            Error::ContentDigest { .. } => (StatusCode::UNAUTHORIZED, format!("{self}")),
            Error::Jrd { .. } => (StatusCode::INTERNAL_SERVER_ERROR, format!("{self}")),
            Error::KeyId { .. } => (StatusCode::INTERNAL_SERVER_ERROR, format!("{self}")),
            Error::MismatchedActorId { .. } => (StatusCode::BAD_REQUEST, format!("{self}")),
            Error::NoUser { username, .. } => {
                (StatusCode::NOT_FOUND, format!("Unknown user {username}"))
            }
            Error::NonUtf8Signature { .. } => (StatusCode::BAD_REQUEST, format!("{self}")),
            Error::OneSignature { .. } => (StatusCode::BAD_REQUEST, format!("{self}")),
            Error::PostUserMismatch { .. } => (StatusCode::NOT_FOUND, format!("{self}")),
            Error::PublicKey { .. } => (StatusCode::UNAUTHORIZED, format!("{self}")),
            Error::ResolveKeyId { .. } => (StatusCode::UNAUTHORIZED, format!("{self}")),
            Error::RequestForgery { .. } => (StatusCode::BAD_REQUEST, format!("{self}")),
            Error::SignatureParse { .. } => (StatusCode::BAD_REQUEST, format!("{self}")),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, format!("{self}")),
        }
    }
}

impl axum::response::IntoResponse for Error {
    fn into_response(self) -> axum::response::Response {
        let (code, msg) = self.as_status_and_msg();
        (code, Json(ErrorResponseBody { error: msg })).into_response()
    }
}

type Result<T> = std::result::Result<T, Error>;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         authentication                                         //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "actor.verification.successes", actor_verification_successes, Sort::IntegralCounter }
define_metric! { "actor.verification.failures", actor_verification_failures, Sort::IntegralCounter }

/// Require a valid signature
///
/// This function is intended to be used as tower middleware. It will look for a `Signature` header
/// containing a [draft-cavage-http-signatures-12] HTTP message signature and validate it. Per the
/// spec, "the `keyId` field is an opaque string that the server can use to look up the component
/// they need to validate the signature." In practice, however, this is an URL where the ActivityPub
/// `Actor` representing the sender can be fetched. On successful validation, this function will
/// clone the `Actor` struct into the request context for the convenience of downstream request
/// consumers.
///
/// [draft-cavage-http-signatures-12]: https://datatracker.ietf.org/doc/html/draft-cavage-http-signatures-12
async fn require_signature(
    State(state): State<Arc<Indielinks>>,
    headers: axum::http::HeaderMap,
    // In order to verify the signature, I need to resolve the keyid to a public key, which means a
    // GET request back to the server. Surprisingly, Mastodon requires even GET requests to be
    // signed. HOWEVER: it is very important that we sign that request with the *instance* key,
    // not a user key, so as to avoid an infinite loop.
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    // I "backed-in" to the curious signature of this function while trying to maintain an
    // implementation of `tower_service::Service` on the outer function. I need access to the
    // request in order to validate the signature, but I also need to pass it on to `next`, below.
    // Passing an immutable borrow here leaves the resulting function failing to implement
    // `Service`, for some reason. So, I move the request into this method, use it, and then return
    // it to the caller.
    async fn require_signature1(
        headers: axum::http::HeaderMap,  // := http::header::headerMap
        request: axum::extract::Request, // := http::request::Request
        instance_key: &UserPrivateKey,
        ap_resolver: Arc<ApResolver>,
    ) -> Result<(axum::extract::Request, ap_entities::Actor)> {
        // Huh. Per <https://datatracker.ietf.org/doc/html/draft-cavage-http-signatures-12>, the
        // signature should be transmitted in an Authorization header, with a scheme of "Signature":
        // "The client is expected to send an Authorization header... where the 'auth-scheme' is
        // 'Signature' and the 'auth-param' parameters meet the requirements listed in ...The
        // Components of a Signature." Mastodon, however, sends a "signature" header 🤷 Not sure how
        // I want to handle this (like, should I accept both?); for now I just want to validate a
        // signature, so in the best traditions of ActivityPub, I'll just take my peer's
        // implementation as definitive.
        let signature_string = headers
            .get_all("signature")
            .into_iter()
            .exactly_one()
            .inspect_err(|err| error!("Expected exactly one signature header: {err:?}"))
            .map_err(|_| OneSignatureSnafu.build())?
            .to_str()
            .context(NonUtf8SignatureSnafu)?;

        verify_signature_core(request, instance_key, ap_resolver, signature_string).await
    }

    match require_signature1(
        headers,
        request,
        &state.instance_state.private_key,
        state.ap_resolver.clone(),
    )
    .await
    {
        Ok((mut request, actor)) => {
            // Place `actor` into the request context for the convenience of downstream consumers
            request.extensions_mut().insert(actor);
            actor_verification_successes.add(1, &[]);
            next.run(request).await
        }
        Err(Error::ActorIsGone {
            request: _,
            backtrace: _,
        }) => {
            // For now, we just respond "202 Accepted". Soon, we'll spawn a background task to
            // remove all references to this actor (that's why we included the original request in
            // the error).
            warn!(
                "The Actor who signed this request is Gone. We need to check to see that this \
                   is a Delete, and if so, scrub the actor from our datastore."
            );
            actor_verification_successes.add(1, &[]);
            StatusCode::ACCEPTED.into_response()
        }
        Err(Error::ToBytes { .. }) => {
            // Regrettably, axum erases the type of it's source: `axum::Error::into_inner()` just
            // returns a `Box<dyn Error...>`. So, I'm _assuming_ that if we failed to collect the
            // request body, that it was too large.
            warn!("While collecting the request body, in order to verify the signature, we errored-out\
                   I'm assuming this is due to the 16Mb length limit we place on the body size.");
            actor_verification_failures.add(1, &[]);
            StatusCode::PAYLOAD_TOO_LARGE.into_response()
        }
        Err(err) => {
            log_error!(err, "indielinks failed to verify an HTTP signature");
            actor_verification_failures.add(1, &[]);
            err.into_response()
        }
    }
}

/// Verify the signature on an incoming request, if present
///
/// This function is intended to be used as tower middleware. It will look for a `Signature` header
/// containing a [draft-cavage-http-signatures-12] HTTP message signature and validate it if found.
/// If it's not found, it will proceed with the call chain.
///
/// [draft-cavage-http-signatures-12]: https://datatracker.ietf.org/doc/html/draft-cavage-http-signatures-12
async fn verify_signature(
    State(state): State<Arc<Indielinks>>,
    headers: axum::http::HeaderMap,
    // In order to verify the signature, I need to resolve the keyid to a public key, which means a
    // GET request back to the server. Surprisingly, Mastodon requires even GET requests to be
    // signed. HOWEVER: it is very important that we sign that request with the *instance* key,
    // not a user key, so as to avoid an infinite loop.
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    // I "backed-in" to the curious signature of this function while trying to maintain an
    // implementation of `tower_service::Service` on the outer function. I need access to the
    // request in order to validate the signature, but I also need to pass it on to `next`, below.
    // Passing an immutable borrow here leaves the resulting function failing to implement
    // `Service`, for some reason. So, I move the request into this method, use it, and then return
    // it to the caller.
    async fn verify_signature1(
        headers: axum::http::HeaderMap,  // := http::header::headerMap
        request: axum::extract::Request, // := http::request::Request
        instance_key: &UserPrivateKey,
        ap_resolver: Arc<ApResolver>,
    ) -> Result<(axum::extract::Request, Option<ap_entities::Actor>)> {
        // Huh. Per <https://datatracker.ietf.org/doc/html/draft-cavage-http-signatures-12>, the
        // signature should be transmitted in an Authorization header, with a scheme of "Signature":
        // "The client is expected to send an Authorization header... where the 'auth-scheme' is
        // 'Signature' and the 'auth-param' parameters meet the requirements listed in ...The
        // Components of a Signature." Mastodon, however, sends a "signature" header 🤷 Not sure how
        // I want to handle this (like, should I accept both?); for now I just want to validate a
        // signature, so in the best traditions of ActivityPub, I'll just take my peer's
        // implementation as definitive.
        let signature_string = headers
            .get_all("signature")
            .into_iter()
            .at_most_one()
            .inspect_err(|err| error!("Expected at most one signature header: {err:?}"))
            .map_err(|_| AtMostOneSignatureSnafu.build())?
            .map(|value| value.to_str().context(NonUtf8SignatureSnafu))
            .transpose()?;

        match signature_string {
            Some(signature_string) => {
                verify_signature_core(request, instance_key, ap_resolver, signature_string)
                    .await
                    .map(|(request, actor)| (request, Some(actor)))
            }
            None => Ok((request, None)),
        }
    }

    match verify_signature1(
        headers,
        request,
        &state.instance_state.private_key,
        state.ap_resolver.clone(),
    )
    .await
    {
        Ok((mut request, Some(actor))) => {
            // Place `actor` into the request context for the convenience of downstream consumers
            request.extensions_mut().insert(actor);
            actor_verification_successes.add(1, &[]);
            next.run(request).await
        }
        Ok((request, None)) => next.run(request).await,
        Err(Error::ActorIsGone {
            request: _,
            backtrace: _,
        }) => {
            // For now, we just respond "202 Accepted". Soon, we'll spawn a background task to
            // remove all references to this actor (that's why we included the original request in
            // the error).
            warn!(
                "The Actor who signed this request is Gone. We need to check to see that this \
                   is a Delete, and if so, scrub the actor from our datastore."
            );
            actor_verification_successes.add(1, &[]);
            StatusCode::ACCEPTED.into_response()
        }
        Err(Error::ToBytes { .. }) => {
            // Regrettably, axum erases the type of it's source: `axum::Error::into_inner()` just
            // returns a `Box<dyn Error...>`. So, I'm _assuming_ that if we failed to collect the
            // request body, that it was too large.
            warn!("While collecting the request body, in order to verify the signature, we errored-out\
                   I'm assuming this is due to the 16Mb length limit we place on the body size.");
            actor_verification_failures.add(1, &[]);
            StatusCode::PAYLOAD_TOO_LARGE.into_response()
        }
        Err(err) => {
            log_error!(err, "indielinks failed to verify an HTTP signature");
            actor_verification_failures.add(1, &[]);
            err.into_response()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                     assorted utilities                                         //
////////////////////////////////////////////////////////////////////////////////////////////////////

async fn verify_signature_core(
    request: axum::extract::Request, // := http::request::Request
    instance_key: &UserPrivateKey,
    ap_resolver: Arc<ApResolver>,
    signature_string: &str,
) -> Result<(axum::extract::Request, ap_entities::Actor)> {
    use crate::authn::picky_602::verify as workaround_602;

    // Sample signature value: "keyId=\"http://localhost:3000/users/admin#main-key\",\
    // algorithm=\"rsa-sha256\",headers=\"host date digest content-type (request-target)\",\
    // signature=\"e6PjagEDONQIWVGvANYVBhW4ckZ6216+Z4XGJOUWsOvO++mYwKP1NtT1jyRUN1rkBx/hLahA\
    // 9B3GDj7JQgiDctcvPVwEtBPYLVuIxAM6zNXkHPugZu+e4NXLLpg9iCJWUenxhvYwT5/CRe9NhYYUQZ1ETL4p\
    // lULh9vBU2tvfNkGBM3gXgqM1yeMFn1HJeRLW0pm7cuRgxSXQHNXejM/iSU18IaaTiW4AvPRKognxRmsX16N1\
    // S2XcWY7wq/LYDG0GJQreL0U+f+5zEu5FhxLhltMb5aL4/bxHTJHfNw58xdi7G49kCb7T4BbxKIRSOJIXciRa\
    // +A+aEo9XNXcOKzDd1g==\""
    let parsed_http_signature = signature_string
        .parse::<HttpSignature>()
        .context(SignatureParseSnafu)?;

    // Alright, the next step is to resolve the "key ID" to an actual, you know, key:
    let key_id = &parsed_http_signature.key_id;
    // We're going just just sign all our requests with the instance actor's key:
    let principal = Either::Right(instance_key.clone());

    // Our next step is to resolve the signing `Actor`. If they're gone, we'll need
    // to toss the incoming request back up to our caller, so split it up now (we'll
    // need to do that, anyway), and resolve the body to `Bytes` (something Send + Sync
    // that we can include in our `Error`).
    let (parts, body) = request.into_parts();

    let bytes = axum::body::to_bytes(body, 16384)
        .await
        .context(ToBytesSnafu)?;

    // This is a little odd, and characteristic of the sort of thing I'm finding in the wild. If
    // we've received a `Delete` of an `Actor`, that entity is likely gone at this point, and if
    // they're not cached, the resulting HTTP call will fail with 410 Gone. Or 403 Forbidden.
    // Or 404 Not Found 🤷
    use crate::ap_entities::Error::FailedAp as FailedApError;
    use crate::ap_resolution::Error::Ap as ApError;

    // The keyId must always be a valid Url.
    let key_id = Url::parse(key_id).context(BadKeyIdSnafu)?;
    let public_key = match ap_resolver
        .keyid_to_public_key(principal.as_ref(), &key_id)
        .await
    {
        Ok(public_key) => public_key,
        Err(ApError {
            source: FailedApError { rsp, backtrace: _ },
        }) if rsp.status() == StatusCode::GONE
            || rsp.status() == StatusCode::FORBIDDEN
            || rsp.status() == StatusCode::NOT_FOUND =>
        {
            warn!(
                "While attempting to fetch public key {key_id}, I was \
                 told that the signing Actor was Gone (http status {}).",
                rsp.status()
            );
            return Err(ActorIsGoneSnafu {
                request: Box::new(http::request::Request::from_parts(parts, bytes)),
            }
            .build());
        }
        Err(err) => {
            return Err(ResolveKeyIdSnafu.into_error(err));
        }
    };

    // Very irritating-- I'll refactor this more cleanly once I get some of the below issues
    // cleaned-up.
    let mut actor_id = public_key.owner().clone();

    let public_key: picky::key::PublicKey = public_key.try_into().context(PublicKeySnafu)?;

    // Per the draft "Implementations MUST be able to discover metadata about the key from the
    // `keyId` such that they can determine the type of digital signature algorithm to employ
    // when creating or verifying signatures."

    // And "Implementers SHOULD derive the digital signature algorithm used by an implementation
    // from the key metadata identified by the `keyId` rather than from [the algorithm] field.
    // If `algorithm` is provided and differs from the key metadata identified by the `keyId`,
    // for example `rsa-sha256` but an EdDSA key is identified via `keyId`, then an
    // implementation MUST produce an error. Implementers should note that previous versions of
    // the `algorithm` parameter did not use the key information to derive the digital signature
    // type and thus could be utilized by attackers to expose security vulnerabilities."

    // Finally "The application verifying the signature MUST derive the digital signature
    // algorithm from the metadata associated with the `keyId` and MUST NOT use the value of
    // `algorithm` from the signed message."

    // TBH, the situation seems like a mess. For now, I'm just hard-coding this to "rsa-sha256":
    debug!(
        "Signature algorithm: {:?}, key kind: {:?}",
        parsed_http_signature.algorithm,
        public_key.kind()
    );

    authn::enforce_cavage_2_3_2_3(&parsed_http_signature).context(Cavage2323Snafu)?;

    // Ok-- let's actually validate the request: verify the body digest. If there's a request
    // body, and the content digest is not part of the signature, I'm going to deny the request.
    // To be fair, I haven't seen this mandated anywhere, but I'm not sure what the point of
    // signing a message and not covering the body (unless the body's empty).
    if !bytes.is_empty() {
        check_sha_256_content_digest(&parts, &bytes).context(ContentDigestSnafu)?;
    }

    // With all that done, we can finally verify the signature:
    if workaround_602(&parsed_http_signature, &public_key, &parts, false)
        // parsed_http_signature
        // .verifier()
        // .signature_method(
        //     &public_key,
        //     SignatureAlgorithm::RsaPkcs1v15(HashAlgorithm::SHA2_256),
        // )
        // .generate_signing_string_using_http_request(&parts)
        // .now(Utc::now().timestamp() as u64)
        // .verify()
        .inspect_err(|err| log_error!(err, "signature validation failed"))
        .is_err()
    {
        // Try again, ignoring the query string
        if parts.uri.query().is_some()
            && workaround_602(&parsed_http_signature, &public_key, &parts, true)
                .inspect_err(|err| log_error!(err, "SECOND signature validation failed"))
                .is_ok()
        {
            debug!("verifying the signature without the query string worked");
        } else {
            // This is a bit speculative: I've been seeing a number of validation failure on messages
            // signed by the indieweb.social instance actor. I compared the public key logged above with
            // that which was returned to a `curl` call, and they were two different keys, leading me to
            // suspect they're rotating the key.

            // Since a bad signature is so rare, I decided to try flushing the `PublicKey` from the cache,
            // re-fetch, and try again. We'll see.
            let public_key = ap_resolver
                .refresh_public_key(principal.as_ref(), &key_id)
                .await
                .context(ResolveKeyIdSnafu)?;
            actor_id = public_key.owner().clone();
            let public_key = public_key.try_into().context(PublicKeySnafu)?;
            if let Err(err) = workaround_602(&parsed_http_signature, &public_key, &parts, false) {
                log_error!(err, "THIRD signature validation failed");
                // Sigh...
                if parts.uri.query().is_some()
                    && workaround_602(&parsed_http_signature, &public_key, &parts, true)
                        .inspect_err(|err| log_error!(err, "FINAL signature validation failed"))
                        .is_ok()
                {
                    debug!("verifying the signature without the query string worked after refreshing the public key");
                } else {
                    return Err(BadSignatureSnafu.into_error(err));
                }
            }
        }
    }

    // Finally, we need to resolve `actor_id` to a full `Actor`-- should be in cache
    let actor = ap_resolver
        .get_actor(principal.as_ref(), &actor_id)
        .await
        .context(ResolveKeyIdSnafu)?;

    // If we're here, we verified the signature; re-assemble the request & pass it on:
    Ok((
        axum::extract::Request::from_parts(parts, bytes.into()),
        actor,
    ))
}

/// Utility function for handling an error in this module's handlers
///
/// Take an [Error], log it at level [ERROR], increment `metric`, and return a response with status
/// code [INTERNAL_SERVER_ERROR] and an [ErrorResponseBody] based on the error.
// This should probably be generalized further, moving the status code into the parameter list
fn handle_err<E: std::error::Error>(
    err: E,
    instrument: &opentelemetry::metrics::Counter<u64>,
) -> axum::response::Response {
    error!("{:#?}", err);
    instrument.add(1, &[]);
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ErrorResponseBody {
            error: Report::from_error(err).to_string(),
        }),
    )
        .into_response()
}

#[derive(AcceptExtractor, Clone, Debug, Default)]
pub enum AcceptHeader {
    #[accept(mediatype = "application/activity+json")]
    ActivityPub,
    #[default]
    #[accept(mediatype = "text/html")]
    Html,
}

/// Set the ContentType header to "application/activity+json", overwriting the previous value, if
/// any
fn patch_content_type(mut rsp: axum::response::Response) -> axum::response::Response {
    rsp.headers_mut().remove(CONTENT_TYPE);
    rsp.headers_mut().insert(
        CONTENT_TYPE,
        "application/activity+json".parse().unwrap(/* known good */),
    );
    rsp
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                        the shared inbox                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "shared_inbox.successes", shared_inbox_successes, Sort::IntegralCounter }
define_metric! { "shared_inbox.announcements", shared_inbox_announcements, Sort::IntegralCounter }
define_metric! { "shared_inbox.creates", shared_inbox_creates, Sort::IntegralCounter }
define_metric! { "shared_inbox.errors", shared_inbox_errors, Sort::IntegralCounter }

// For now, I'm logging the full request body for everything that shows-up at the shared inbox
async fn log_request(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    // "For security reasons, Bytes will, by default, not accept bodies larger than 2MB. This also
    // applies to extractors that uses Bytes internally such as String, Json, and Form."
    // <https://docs.rs/axum/latest/axum/extract/struct.DefaultBodyLimit.html>
    match axum::body::to_bytes(body, 2097152usize /* 2Mb */).await {
        Ok(bytes) => {
            info!(
                "Request Signature header: {:?}",
                parts.headers.get(HeaderName::from_static("signature"))
            );
            if bytes.len() < 6144 {
                info!("Request body: {}", String::from_utf8_lossy(&bytes));
            } else {
                info!(
                    "Refusing to log a request body that is {} bytes in length.",
                    bytes.len()
                );
            }
            next.run(http::Request::from_parts(
                parts,
                axum::body::Body::from(bytes),
            ))
            .await
        }
        Err(err) => {
            error!("While logging the request body, {err:?}");
            (StatusCode::UNPROCESSABLE_ENTITY, format!("{err:?}")).into_response()
        }
    }
}

// This surely belongs somewhere else
async fn in_reply_for_uuid(
    storage: &(dyn StorageBackend + Send + Sync),
    id: &Uuid,
) -> Result<InReply> {
    // This seems ornate, just to figure out the sort of thing to which this reply applies--
    // index. It's also vaguely duplicative of the logic elsewhere (`actor::get_post()`, and
    // `app_logic::get_post_replies()`, at the time of this writing).
    match storage
        .get_post_by_id(&PostId::from_uuid(*id))
        .await
        .context(GetPostSnafu { id: *id })?
    {
        Some(post) => Ok(InReply::Post(post.id())),
        None => match storage
            .get_like_reply_share(id)
            .await
            .context(StorageSnafu)?
        {
            Some(LikeReplyShare::Like(like)) => IdIsLikeSnafu { id: like.id() }.fail(),
            Some(LikeReplyShare::Reply(reply)) => Ok(InReply::Reply(reply.id())),
            Some(LikeReplyShare::Share(share)) => Ok(InReply::Share(share.id())),
            None => IdIsInvalidSnafu { id: *id }.fail(),
        },
    }
}

/// Handle `Note` creation
///
/// Any `Create` AP entity sent to the shared inbox will wind-up here. We can receive them for
/// a few reasons:
///
/// - a reply has been made to a Post on this instance: in this case, the `in_reply_to` field of the
///   enclosed `Note` will name an indielinks post residing on this instance
///
/// - an indielinks [User] on this instance has been mentioned: in this case, the `to` or `cc`
///   fields will include that [UserId]; if the actor mentioning that user has followers on this
///   instance, that actor's followers will also be listed as recipients
///
/// - else, this is an ActivityPub `Note` made by some actor with followers on this instance
async fn accept_create(
    actor: &ap_entities::Actor,
    create: &Create,
    storage: &(dyn StorageBackend + Send + Sync),
    origin: &Origin,
    timelines: Arc<Mutex<HomeTimelines>>,
) -> Result<()> {
    // I'm going to log aggressively here, as I explore the corners of the ActivityPub protocol:
    info!("In receipt of a Create: {:?}", create);

    // At this time, we're expecting the `Create` entity's `object` attribute to be a `Note`-- the `Note`
    // corresponding to a Post made by some user.
    let note = match create.object() {
        ap_entities::CreateObject::Note(note) => note.clone(),
        ap_entities::CreateObject::Question(question) => question.clone().into(),
    };

    debug!("The Create denotes the creation of the note {:?}", note);

    let (visibility, mut local_recipients) =
        derive_visibility(create.to(), create.cc(), origin).context(VisibilitySnafu)?;

    // I expected to have a `Create` whose `object` field is a `Note` containing an `inReplyTo`
    // field naming a post on this instance. *However*, sometimes Mastodon relays replies to people
    // I follow. In that case, the message will be signed by my followee. Ah... ActivityPub!
    if actor.id() != create.actor() {
        // In this case, we expect the enclosed `Note` to have an `in_reply_to` field that is
        // an extension of the signing `Actor` id.
        if !note
            .in_reply_to()
            .map(|url| url.to_string())
            .map(|url| url.starts_with(actor.id().as_str()))
            .unwrap_or(false)
        {
            warn!(
                    "I have a `Create` signed by {}, while the `Create` itself reports an actor of {}. \
                     I'm assuming this is a reply to {} who has followers on this instance.",
                    actor.id(), // Url::url
                    create.actor(),
                    actor.id(), // Url::url
                )
        }
    }

    let mut followers = actor.id().clone();
    followers
        .path_segments_mut()
        .map_err(|_| {
            ActorCannotBeABaseSnafu {
                id: Box::new(actor.id().clone()),
            }
            .build()
        })?
        .pop_if_empty()
        .push("followers");

    local_recipients.push(Recipient::new(origin, &followers).context(FollowersSnafu {
        id: actor.id().clone(),
    })?);

    debug!(
        "This Create has visibility {:?} and local recipients {:?}",
        visibility, local_recipients
    );

    let recipients = resolve_recipients(local_recipients.iter(), storage)
        .await
        .context(RecipientsSnafu {
            recipients: local_recipients.clone(),
        })?;

    debug!("Recipients: {recipients:#?}");

    // This logic is a mess; but I want to get the test suite workingi before I refactor.
    let _reply = match note
        .in_reply_to()
        .and_then(|reply| username_and_postid_from_url(origin, reply).ok())
    {
        Some((username, id)) => {
            debug!(
                "The Note is (allegedly) in response to post/reply/share {} by user {}.",
                id, username
            );
            let user = user_for_username(storage, &username)
                .await
                .context(UserSnafu {
                    username: username.clone(),
                })?;
            let in_reply = in_reply_for_uuid(storage, &id).await;
            if let Ok(in_reply) = in_reply {
                storage
                    .add_post_reply(&IncomingReply::new(
                        *user.id(),
                        note.id().clone(),
                        in_reply,
                        note.attributed_to().clone(),
                        visibility,
                        // Irritating, as this has already been sanitized:
                        note.content().as_ref().to_owned(),
                        note.replies().map(|replies| replies.id().clone()),
                    ))
                    .await
                    .context(StorageSnafu)?;
                true
            } else {
                false
            }
        }
        None => false,
    };

    // Regardless of the precise flavor of `Create`, add this to the recipients' home timelines as a
    // `Note`:
    iter(recipients)
        .for_each(|recipient| {
            let timelines = timelines.clone();
            let note = note.clone();
            async move {
                if let Some(timeline) = timelines.lock().await.get_mut(&recipient) {
                    debug!("Inserting this Note into the timeline for {recipient}");
                    timeline.add(Item::Note(Box::new(note)))
                }
            }
        })
        .await;

    Ok(())
}

/// Accept a share
///
/// Any `Announce` AP entity sent to the shared inbox will end here. This could be a share of an
/// indielinks user's [Post], in which case it will be written-down in the `post_shares` table, or
/// it could simply be a share of a generic ActivityPub post where the sharer is followed by a user
/// on this instance. In either event, the [Note] will be cached and added to the timelines of all
/// followers of the actor who originated the `Announce`.
async fn accept_share(
    actor: &ap_entities::Actor,
    announce: &Announce,
    storage: &(dyn StorageBackend + Send + Sync),
    origin: &Origin,
    instance_actor_priv: &UserPrivateKey,
    ap_resolver: Arc<ApResolver>,
    timelines: Arc<Mutex<HomeTimelines>>,
) -> Result<()> {
    // I expect to have a `Create` whose `object` field references a `Note` containing the original
    // post on this instance. Ah... ActivityPub!
    if actor.id() != announce.actor() {
        warn!(
            "I have a `Create` signed by {}, while the `Create` itself reports an actor of {}. \
               This seems weird and I'm not comfortable with it: rejecting this request.",
            actor.id(),
            announce.actor()
        );
        return ActorMismatchSnafu {
            bearer: Box::new(actor.id().clone()),
            payload: Box::new(announce.actor().clone()),
        }
        .fail();
    }

    // I'm going to log aggressively here, as I explore the corners of the ActivityPub protocol:
    warn!("In receipt of an Announce: {:?}", announce);

    let object = announce.object();

    debug!("This Announce relates to the object {}", object);

    // Should I change the signature of `username_and_postid_from_url()` to make a non-match not an
    // error condition? It's called from a number of locations, so I want to see if this issue crops
    // up anywhere else, first.
    let _postid = match username_and_postid_from_url(origin, object) {
        Ok((_, postid)) => Some(postid),
        Err(crate::ap_entities::Error::MismatchedOrigin { .. }) => None,
        Err(err) => {
            return Err(BadObjectSnafu {
                url: Box::new(announce.object().clone()),
            }
            .into_error(err))
        }
    };

    let (visibility, local_recipients) =
        derive_visibility(announce.to(), announce.cc(), origin).context(VisibilitySnafu)?;

    debug!("This Announce has visibility {:?}", visibility);
    debug!(
        "This Announce is addressed to the following local users: {:?}",
        local_recipients
    );

    // Alright-- at this point, we've stored the share, but there may be other recipients to whom
    // this message was addressed, including recpients in the form of "https://so-and-so/followers"
    let recipients = resolve_recipients(local_recipients.iter(), storage)
        .await
        .context(RecipientsSnafu {
            recipients: local_recipients.clone(),
        })?;

    // Add this to the recipients' home timelines as a `Note`. First, we need to recover the
    // actual note:
    let note = ap_resolver
        .note_id_to_note(Right(instance_actor_priv), announce.object())
        .await
        .context(ApResolutionSnafu)?;

    iter(recipients)
        .for_each(|recipient| {
            let timelines = timelines.clone();
            let note = note.clone();
            async move {
                if let Some(timeline) = timelines.lock().await.get_mut(&recipient) {
                    timeline.add(Item::Share(Box::new(Share::from_parts(
                        announce.id().clone(),
                        announce.actor().clone(),
                        *announce.published(),
                        announce.object().clone(),
                        note.content().clone(),
                    ))))
                }
            }
        })
        .await;

    Ok(())
}

/// `/inbox` handler
///
/// This is the indielinks instance shared inbox. Replies & boosts/shares of our posts come here, as
/// do mentions, as well as posts & replies by people _we_ follow. No idea what else might show-up
/// 🤷. I provide no response body at this time.
async fn shared_inbox(
    State(state): State<Arc<Indielinks>>,
    Extension(actor): Extension<ap_entities::Actor>,
    axum::extract::Json(body): axum::extract::Json<AnnounceCreateOrDelete>,
) -> axum::response::Response {
    async fn shared_inbox1(
        actor: &ap_entities::Actor,
        body: &AnnounceCreateOrDelete,
        storage: &(dyn StorageBackend + Send + Sync),
        origin: &Origin,
        instance_actor_priv: &UserPrivateKey,
        ap_resolver: Arc<ApResolver>,
        timelines: Arc<Mutex<HomeTimelines>>,
    ) -> Result<()> {
        match body {
            // AFAIK, an `Announce` is strictly used to notify us that someone has shared one of our
            // posts.
            AnnounceCreateOrDelete::Announce(announce) => {
                shared_inbox_announcements.add(1, &[]);
                accept_share(
                    actor,
                    announce,
                    storage,
                    origin,
                    instance_actor_priv,
                    ap_resolver,
                    timelines,
                )
                .await
            }
            AnnounceCreateOrDelete::Create(create) => {
                shared_inbox_creates.add(1, &[]);
                accept_create(actor, create, storage, origin, timelines).await
            }
            AnnounceCreateOrDelete::Delete(delete) => {
                warn!(
                    "We have received a request to Delete {}. This request will be silently \
                       ignored for now, but we should remove it from our datastore.",
                    delete.object()
                );
                Ok(())
            }
        }
    }

    match shared_inbox1(
        &actor,
        &body,
        state.storage.as_ref(),
        &state.origin,
        &state.instance_state.private_key,
        state.ap_resolver.clone(),
        state.home_timelines.clone(),
    )
    .await
    {
        Ok(_) => {
            shared_inbox_successes.add(1, &[]);
            (StatusCode::ACCEPTED, ()).into_response()
        }
        Err(err) => {
            error!("{:#?}", err);
            shared_inbox_errors.add(1, &[]);
            err.as_status_and_msg().into_response()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                  `/users/{username}` handler                                   //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "actor.retrieved", actor_retrieved, Sort::IntegralCounter }
define_metric! { "actor.errors", actor_errors, Sort::IntegralCounter }

/// `/users/{username}` handler
///
/// Return the ActivityPub [Person] corresponding to `username`. This can be as JSON-LD (if the
/// Accept header is set to "application/activity+json") or HTML (if it's not given, or if it's set
/// to "text/html").
///
/// [Person]: https://www.w3.org/TR/activitystreams-vocabulary/#dfn-person
async fn actor(
    State(state): State<Arc<Indielinks>>,
    axum::extract::Path(username): axum::extract::Path<Username>,
    accept: AcceptHeader,
) -> axum::response::Response {
    async fn actor1(
        origin: &Origin,
        storage: &(dyn StorageBackend + Send + Sync),
        username: &Username,
    ) -> Result<Actor> {
        let user = user_for_username(storage, username)
            .await
            .context(UserSnafu {
                username: username.clone(),
            })?;
        let actor = Actor::new(&user, origin).context(ActorSnafu)?;

        debug!("Serving Actor: {actor:?}");

        Ok(actor)
    }

    match actor1(&state.origin, state.storage.as_ref(), &username).await {
        Ok(actor) => match accept {
            AcceptHeader::ActivityPub => match actor.as_jld(None) {
                Ok(jld) => {
                    actor_retrieved.add(1, &[]);
                    patch_content_type((StatusCode::OK, jld.to_string()).into_response())
                }
                Err(err) => handle_err(err, actor_errors.deref()),
            },
            AcceptHeader::Html => match actor.as_html() {
                Ok(html) => {
                    actor_retrieved.add(1, &[]);
                    (StatusCode::OK, html.to_string()).into_response()
                }
                Err(err) => handle_err(err, actor_errors.deref()),
            },
        },
        Err(err @ Error::User { .. }) => {
            error!("{}", err);
            posts_served.add(1, &[]);
            StatusCode::NOT_FOUND.into_response()
        }
        Err(err) => handle_err(err, actor_errors.deref()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                               `/users/{username}/inbox` handler                                //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "inbox.follows", inbox_follows, Sort::IntegralCounter }
define_metric! { "inbox.likes", inbox_likes, Sort::IntegralCounter }
define_metric! { "inbox.undos", inbox_undos, Sort::IntegralCounter }
define_metric! { "inbox.accepts", inbox_accepts, Sort::IntegralCounter }
define_metric! { "inbox.errors", inbox_errors, Sort::IntegralCounter }

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       Accepting a Follow                                       //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// A UUID identifying the background task [AcceptFollow]
// 88aec562-6c5e-4819-8b1d-c05ad683b117
const ACCEPT_FOLLOW: Uuid = Uuid::from_fields(
    0x88aec562,
    0x6c5e,
    0x4819,
    &[0x8b, 0x1d, 0xc0, 0x5a, 0xd6, 0x83, 0xb1, 0x17],
);

/// A background task for sending an [Accept] in response to a [Follow] request.
#[derive(Debug, Deserialize, Serialize)]
struct AcceptFollow {
    user: User,
    origin: Origin,
    actor_inbox: Url,
    follow: Follow,
}

impl AcceptFollow {
    pub fn new(user: &User, origin: &Origin, actor_inbox: &Url, follow: &Follow) -> AcceptFollow {
        AcceptFollow {
            user: user.clone(),
            origin: origin.clone(),
            actor_inbox: actor_inbox.clone(),
            follow: follow.clone(),
        }
    }
}

use background_tasks::Error as BckError;

#[async_trait]
impl Task<Context> for AcceptFollow {
    #[tracing::instrument(skip_all, fields(accept.follow.id = %self.follow.object_id()))]
    async fn exec(self: Box<Self>, context: Context) -> StdResult<(), background_tasks::Error> {
        debug!(
            "Sending an Accept in the background for {} to {}",
            self.user.username(),
            self.actor_inbox
        );

        async fn exec1(this: Box<AcceptFollow>, context: Context) -> Result<()> {
            let mut client2 = context.ap_client.clone();
            ap_request_no_response(
                &mut client2,
                &this.origin,
                Left(&this.user),
                &this.actor_inbox,
                Method::POST,
                None,
                &Accept::for_follow(this.user.username(), &this.follow, &this.origin)
                    .context(AcceptResponseSnafu)?,
            )
            .await
            .context(RequestSnafu)
        }

        exec1(self, context).await.map_err(BckError::new)
    }
}

impl TaggedTask<Context> for AcceptFollow {
    type Tag = Uuid;
    fn get_tag() -> Self::Tag {
        ACCEPT_FOLLOW
    }
}

inventory::submit! {
    BackgroundTask {
        id: ACCEPT_FOLLOW,
        de: |buf| { Ok(Box::new(rmp_serde::from_slice::<AcceptFollow>(buf).unwrap())) }
    }
}

/// Accept a follow request
///
/// `user` is the [User] being followed. `follow` is the [Follow] request as received on the wire,
/// `actor` is the follow request sender as authenticated from the request signature.
///
/// Post an [Accept] response to the `actor` inbox and, on success, update `user` to have the new
/// follower.
async fn accept_follow(
    user: &User,
    follow: &Follow,
    actor: &ap_entities::Actor,
    storage: &(dyn StorageBackend + Send + Sync),
    task_sender: Arc<BackgroundTasks>,
    origin: &Origin,
) -> Result<()> {
    debug!(
        "Accepting a Follow request for {}; request follows: {:?}",
        user.username(),
        follow
    );

    // `actor` is read off the Signature header to the request (i.e. this is authenticated); let's
    // check to be sure that the actor in the request matches-up-- it would be weird if Alice was
    // sending a follow request on behalf of Bob.
    if follow.actor_id() != actor.id() {
        return MismatchedActorIdSnafu {
            signature: actor.id().as_str().to_owned(),
            request: follow.actor_id().as_str().to_owned(),
        }
        .fail();
    }

    warn!("In receipt of a follow: {follow:#?}");

    // We need to send an `Accept` in response-- do it in a background task:
    task_sender
        .as_ref()
        .send(AcceptFollow::new(user, origin, actor.inbox(), follow))
        .await
        .context(TaskSendSnafu)?;

    storage
        // Urp!?
        .add_follower(user, &actor.id().clone().into())
        .await
        .context(StorageSnafu)
}

/// Accept a [Like] for one of `user`'s posts.
async fn accept_like(
    user: &User,
    like: &Like,
    actor: &Actor,
    origin: &Origin,
    storage: &(dyn StorageBackend + Send + Sync),
) -> Result<()> {
    info!("Received a Like: {:?}", like);

    // Let's first check that the Actor sending us this like matches the Actor who signed the
    // request (it would be weird if Mallory were sending a Like on behalf of Alice).
    if like.actor_id() != actor.id() {
        return MismatchedActorIdSnafu {
            signature: actor.id().as_str().to_owned(),
            request: like.actor_id().as_str().to_owned(),
        }
        .fail();
    }

    // We have, in `like`, an `Url` naming the post that was liked. We resolve that to a `Post` by
    // first extracting the post ID from that URL...
    let (username, postid) =
        username_and_postid_from_url(origin, like.object()).context(BadPostSnafu {
            url: Box::new(like.object().clone()),
        })?;
    if username != *user.username() {
        error!(
            "The Like {:?} was posted to the inbox of a different user ({}) than that who made \
                the post that was liked ({}). This is weird and uncomfortable-- failing the request.",
            like,
            user.username(),
            username
        );
        return PostUserMismatchSnafu {
            postid,
            requested_username: user.username().clone(),
            actual_username: username,
        }
        .fail();
    }

    warn!("In receipt of a like: {like:#?}");

    let in_reply = in_reply_for_uuid(storage, &postid).await?;

    storage
        .add_post_like(&IncomingLike::new(
            *user.id(),
            like.id().clone(),
            like.actor_id().clone(),
            in_reply,
        ))
        .await
        .context(StorageSnafu)?;

    Ok(())
}

// This is a stub.
async fn accept_undo(actor: &Actor, undo: &Undo) -> Result<()> {
    warn!("In receipt of an Undo: {:?}", undo);

    if actor.id() != undo.actor_id() {
        return MismatchedActorIdSnafu {
            signature: actor.id().as_str().to_owned(),
            request: undo.actor_id().as_str().to_owned(),
        }
        .fail();
    }

    Ok(())
}

async fn accept_accept(
    user: &User,
    actor: &ap_entities::Actor,
    accept: &Accept,
    storage: &(dyn StorageBackend + Send + Sync),
) -> Result<()> {
    // Ahhh... ActivityPub: so many points of failure. I expect that the object of this `Accept` is
    // the same actor as the sender. Let's verify that, and reject the `Accept` if they don't
    // match-up.
    if actor.id() != accept.object_id() {
        warn!(
            "I have received an Accept from {}, but the request was signed by {}; this is weird \
               and I'm not comfortable with it-- rejecting the request.",
            accept.object_id(),
            actor.id()
        );
        return ActorMismatchSnafu {
            bearer: Box::new(actor.id().clone()),
            payload: Box::new(accept.object_id().clone()),
        }
        .fail();
    }

    warn!("In receipt of an Accept: {accept:#?}");

    if !storage
        .confirm_following(user, &actor.id().into())
        .await
        .context(StorageSnafu)?
    {
        warn!("Failed to accept {accept:?} in storage!")
    }
    Ok(())
}

/// ActivityPub user inbox
///
/// This is still work in progress. In order to accept a `Follow`, I need to send an `Accept` back.
/// A `Like` or a `Boost` doesn't need any particular response (tho of course we'll send back an
/// HTTP response, it'll just have an empty body).
async fn inbox(
    State(state): State<Arc<Indielinks>>,
    axum::extract::Path(username): axum::extract::Path<Username>,
    Extension(actor): Extension<ap_entities::Actor>,
    axum::extract::Json(body): axum::extract::Json<InboxPayload>,
) -> axum::response::Response {
    async fn inbox1(
        body: &InboxPayload,
        username: &Username,
        actor: &ap_entities::Actor,
        origin: &Origin,
        storage: &(dyn StorageBackend + Send + Sync),
        task_sender: Arc<BackgroundTasks>,
    ) -> Result<()> {
        let user = storage
            .user_for_name(username.as_ref())
            .await
            .context(StorageSnafu)?
            .context(NoUserSnafu {
                username: username.clone(),
            })?;
        match body {
            InboxPayload::Follow(follow) => {
                inbox_follows.add(1, &[]);
                accept_follow(&user, follow, actor, storage, task_sender, origin).await
            }
            InboxPayload::Like(like) => {
                inbox_follows.add(1, &[]);
                accept_like(&user, like, actor, origin, storage).await
            }
            InboxPayload::Undo(undo) => {
                inbox_undos.add(1, &[]);
                accept_undo(actor, undo).await
            }
            InboxPayload::Accept(accept) => {
                inbox_accepts.add(1, &[]);
                accept_accept(&user, actor, accept, storage).await
            }
        }
    }

    fn handle_err(err: Error) -> axum::response::Response {
        error!("{:#?}", err);
        inbox_errors.add(1, &[]);
        err.into_response()
    }

    match inbox1(
        &body,
        &username,
        &actor,
        &state.origin,
        state.storage.as_ref(),
        state.task_sender.clone(),
    )
    .await
    {
        Ok(_) => (StatusCode::CREATED, ()).into_response(),
        Err(err) => handle_err(err),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           Followers                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "followers.pages", followers_pages, Sort::IntegralCounter }
define_metric! { "followers.errors", followers_errors, Sort::IntegralCounter }

// No query params => None, "?page=1" => Some(1)
#[derive(Clone, Debug, Deserialize)]
struct CollectionPagination {
    page: Option<usize>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CollectionPage {
    pub id: Url,
    pub total_items: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first: Option<Url>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<Url>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub part_of: Option<Url>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ordered_items: Option<Vec<StorUrl>>,
}

impl ToJld for CollectionPage {
    fn get_type(&self) -> ap_entities::Type {
        match self.part_of {
            Some(_) => ap_entities::Type::CollectionPage,
            None => ap_entities::Type::OrderedCollection,
        }
    }
}

/// Retrieve a user's followers collection
async fn followers(
    State(state): State<Arc<Indielinks>>,
    axum::extract::Path(username): axum::extract::Path<Username>,
    axum::extract::Query(pagination): axum::extract::Query<CollectionPagination>,
) -> axum::response::Response {
    async fn followers1(
        username: &Username,
        storage: &(dyn StorageBackend + Send + Sync),
        origin: &Origin,
        page: Option<usize>,
        page_size: usize,
    ) -> Result<CollectionPage> {
        // Lookup the User by username...
        let user = storage
            .user_for_name(username.as_ref())
            .await
            .map_err(|err| StorageSnafu.into_error(err))?
            .ok_or(
                NoUserSnafu {
                    username: username.clone(),
                }
                .build(),
            )?;
        // and extract their followers:
        let followers = storage
            .get_followers(&user)
            .await
            .context(FollowersGetStreamSnafu)?;
        let num_followers = followers.size_hint().0;
        let followers_id = make_user_followers(username, origin).context(ApIdSnafu)?;
        let first = followers_id.join("?page=0").context(JoinSnafu)?;
        // What we do now depends on `page`; if...
        match page {
            Some(page_num) => {
                // we have a page, we need to extract the corresponding chunk from `followers`...
                let items = match followers.chunks(page_size).skip(page_num).next().await {
                    Some(chunk) => chunk
                        .into_iter()
                        .collect::<StdResult<Vec<Follower>, _>>()
                        .context(FollowersStreamSnafu)?
                        .into_iter()
                        .map(|follower| follower.actor_id().clone())
                        .collect::<Vec<StorUrl>>(),
                    None => vec![],
                };
                // conditionally compute the `next` attribute...
                let next = ((page_num + 1) * page_size < num_followers).then_some(
                    followers_id
                        .join(&format!("?page={}", page_num + 1))
                        .context(JoinSnafu)?,
                );
                // and finally construct our page:
                CollectionPage {
                    id: followers_id.clone(),
                    total_items: num_followers,
                    first: Some(first),
                    next,
                    part_of: Some(followers_id),
                    ordered_items: Some(items),
                }
            }
            // Otherwise, we just return the "top" of the OrderedCollection, which will contain an
            // attribute (`first`) that tells our caller how to begin the pagination:
            None => CollectionPage {
                id: followers_id,
                total_items: num_followers,
                first: Some(first),
                next: None,
                part_of: None,
                ordered_items: None,
            },
        }
        .pipe(Ok)
    }

    match followers1(
        &username,
        state.storage.as_ref(),
        &state.origin,
        pagination.page,
        state.collection_page_size,
    )
    .await
    {
        Ok(ref page) => match Jld::new(page, None) {
            Ok(jrd) => {
                followers_pages.add(1, &[]);
                patch_content_type((StatusCode::OK, jrd.to_string()).into_response())
            }
            Err(err) => handle_err(err, followers_errors.deref()),
        },
        Err(err) => handle_err(err, followers_errors.deref()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           Following                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "following.pages", following_pages, Sort::IntegralCounter }
define_metric! { "following.errors", following_errors, Sort::IntegralCounter }

/// Retrieve a user's following collection
async fn following(
    State(state): State<Arc<Indielinks>>,
    axum::extract::Path(username): axum::extract::Path<Username>,
    axum::extract::Query(pagination): axum::extract::Query<CollectionPagination>,
) -> axum::response::Response {
    async fn following1(
        username: &Username,
        storage: &(dyn StorageBackend + Send + Sync),
        origin: &Origin,
        page: Option<usize>,
        page_size: usize,
    ) -> Result<CollectionPage> {
        // Factor this out (shared by `followers()`, above, at the least):
        let user = storage
            .user_for_name(username.as_ref())
            .await
            .map_err(|err| StorageSnafu.into_error(err))?
            .ok_or(
                NoUserSnafu {
                    username: username.clone(),
                }
                .build(),
            )?;

        let following = storage
            .get_following(&user)
            .await
            .context(FollowGetStreamSnafu)?;
        let (num_following, _) = following.size_hint();
        let following_id = make_user_following(username, origin).context(ApIdSnafu)?;
        let first = following_id.join("?page=0").context(JoinSnafu)?;
        match page {
            Some(page_num) => {
                let items = match following.chunks(page_size).skip(page_num).next().await {
                    Some(chunk) => chunk.into_iter().collect::<StdResult<Vec<Following>, _>>(),
                    None => Ok(vec![]),
                }
                .context(FollowStreamSnafu)?
                .into_iter()
                .map(|f| f.actor_id().clone())
                .collect::<Vec<StorUrl>>();
                // conditionally compute the `next` attribute...
                let next = ((page_num + 1) * page_size < num_following).then_some(
                    following_id
                        .join(&format!("?page={}", page_num + 1))
                        .context(JoinSnafu)?,
                );
                // and finally construct our page:
                CollectionPage {
                    id: following_id.clone(),
                    total_items: num_following,
                    first: Some(first),
                    next,
                    part_of: Some(following_id),
                    ordered_items: Some(items),
                }
            }
            None => CollectionPage {
                id: following_id,
                total_items: num_following,
                first: Some(first),
                next: None,
                part_of: None,
                ordered_items: None,
            },
        }
        .pipe(Ok)
    }

    match following1(
        &username,
        state.storage.as_ref(),
        &state.origin,
        pagination.page,
        state.collection_page_size,
    )
    .await
    {
        Ok(ref page) => match Jld::new(page, None) {
            Ok(jrd) => {
                following_pages.add(1, &[]);
                patch_content_type((StatusCode::OK, jrd.to_string()).into_response())
            }
            Err(err) => handle_err(err, following_errors.deref()),
        },
        Err(err) => handle_err(err, following_errors.deref()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                               `/users/{username}/outbox` handler                               //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "outbox.pages", outbox_pages, Sort::IntegralCounter }
define_metric! { "outbox.errors", outbox_errors, Sort::IntegralCounter }

/// Retrieve a user's outbox ordered collection
// It's kind of irritating that we're not reusing type `CollectionPage`, althought it's
// not quite the correct shape for this case. Still. It would be an interesting exercise
// to unify it with `OutboxRsp`.
#[axum::debug_handler]
async fn outbox(
    State(state): State<Arc<Indielinks>>,
    extract::Path(username): extract::Path<Username>,
    Query(request): Query<UserOutboxRequest>,
) -> axum::response::Response {
    async fn outbox1(
        state: Arc<Indielinks>,
        username: &Username,
        request: UserOutboxRequest,
    ) -> Result<OutboxResponse> {
        // Factor this out (shared by `followers()`, above, at the least):
        let user = state
            .storage
            .user_for_name(username.as_ref())
            .await
            .map_err(|err| StorageSnafu.into_error(err))?
            .ok_or(
                NoUserSnafu {
                    username: username.clone(),
                }
                .build(),
            )?;

        handle_outbox_or_redirect(state, &user, request)
            .await
            .context(OutboxSnafu)
    }

    match outbox1(state, &username, request)
        .await
        .and_then(|rsp| Jld::new(&rsp, None).context(JrdSnafu))
    {
        Ok(doc) => {
            debug!("Serving outbox: {doc:#?}");
            // It would be useful to tag this metric by "username", so as to be able to tease-out
            // problematic users when the underlying metric is, overall, behaving well. Regrettably,
            // each *value* for a tag creates a new metric series in AWS CloudWatch, leading to a
            // geometric explosion in costs.
            outbox_pages.add(1, &[]);
            patch_content_type((StatusCode::OK, doc.to_string()).into_response())
        }
        Err(err) => handle_err(err, outbox_errors.deref()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                             Posts                                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "posts.served", posts_served, Sort::IntegralCounter }
define_metric! { "posts.errors", posts_errors, Sort::IntegralCounter }

/// Handler for `/users/{username}/posts/{postid}`, where `postid` could refer to an indielinks
/// [Post], or an outgoing [Reply] or [Share] by an [Actor] on this instance.
async fn get_post(
    State(state): State<Arc<Indielinks>>,
    axum::extract::Path((username, entityid)): axum::extract::Path<(Username, Uuid)>,
    accept: AcceptHeader,
) -> axum::response::Response {
    match get_note(&state.origin, state.storage.as_ref(), &username, &entityid).await {
        Ok(note) => match accept {
            AcceptHeader::ActivityPub => match note.as_jld(None) {
                Ok(jld) => {
                    posts_served.add(1, &[]);
                    patch_content_type((StatusCode::OK, jld.to_string()).into_response())
                }
                Err(err) => handle_err(err, posts_errors.deref()),
            },
            AcceptHeader::Html => match note.as_html() {
                Ok(html) => {
                    posts_served.add(1, &[]);
                    (StatusCode::OK, html.to_string()).into_response()
                }
                Err(err) => handle_err(err, posts_errors.deref()),
            },
        },
        Err(err @ crate::storage::Error::NoPost { .. }) => {
            error!("{}", err);
            // It would be useful to tag this metric by "username", so as to be able to tease-out
            // problematic users when the underlying metric is, overall, behaving well. Regrettably,
            // each *value* for a tag creates a new metric series in AWS CloudWatch, leading to a
            // geometric explosion in costs.
            posts_errors.add(1, &[]);
            StatusCode::NOT_FOUND.into_response()
        }
        Err(err) => handle_err(err, posts_errors.deref()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                          `/users/{username}/posts/{post_id}/replies`                           //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "replies.pages", replies_pages, Sort::IntegralCounter }
define_metric! { "replies.errors", replies_errors, Sort::IntegralCounter }

async fn get_post_replies(
    State(state): State<Arc<Indielinks>>,
    axum::extract::Path((username, entityid)): axum::extract::Path<(Username, Uuid)>,
    Query(request): Query<PostRepliesRequest>,
) -> axum::response::Response {
    async fn get_post_replies1(
        state: Arc<Indielinks>,
        username: &Username,
        entityid: &Uuid,
        request: PostRepliesRequest,
    ) -> Result<RepliesResponse> {
        // Factor this out (shared by `followers()`, above, at the least):
        let user = state
            .storage
            .as_ref()
            .user_for_name(username.as_ref())
            .await
            .map_err(|err| StorageSnafu.into_error(err))?
            .ok_or(
                NoUserSnafu {
                    username: username.clone(),
                }
                .build(),
            )?;

        crate::app_logic::get_post_replies(
            state,
            &user,
            entityid,
            request
                .pagination_token
                .map(|token| (token, request.page_size.unwrap_or(nonzero!(20usize)))),
        )
        .await
        .context(PostRepliesSnafu)
    }

    match get_post_replies1(state, &username, &entityid, request)
        .await
        .and_then(|rsp| Jld::new(&rsp, None).context(JrdSnafu))
    {
        Ok(doc) => {
            debug!("Serving replies: {doc:#?}");
            // It would be useful to tag this metric by "username", so as to be able to tease-out
            // problematic users when the underlying metric is, overall, behaving well. Regrettably,
            // each *value* for a tag creates a new metric series in AWS CloudWatch, leading to a
            // geometric explosion in costs.
            replies_pages.add(1, &[]);
            patch_content_type((StatusCode::OK, doc.to_string()).into_response())
        }
        Err(err) => handle_err(err, replies_errors.deref()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         instance actor                                         //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "instance_actor.served", instance_actor_served, Sort::IntegralCounter }
define_metric! { "instance_actor.errors", instance_actor_errors, Sort::IntegralCounter }

async fn instance_actor(State(state): State<Arc<Indielinks>>) -> axum::response::Response {
    fn instance_actor1(state: Arc<Indielinks>) -> Result<InstanceActor> {
        InstanceActor::new(
            &state.origin,
            state
                .instance_state
                .public_key
                .to_pem()
                .context(PublicKeyPemSnafu)?
                .as_str(),
        )
        .context(InstanceActorSnafu)
    }

    match instance_actor1(state) {
        // The instance actor always goes back as JLD, never HTML
        Ok(actor) => match Jld::new(&actor, None) {
            Ok(jld) => {
                instance_actor_served.add(1, &[]);
                patch_content_type((StatusCode::OK, jld.to_string()).into_response())
            }
            Err(err) => handle_err(err, instance_actor_errors.deref()),
        },
        Err(err) => handle_err(err, instance_actor_errors.deref()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                      per-user Atom feeds                                       //
////////////////////////////////////////////////////////////////////////////////////////////////////

define_metric! { "delicious.feed.successes", delicious_feed_successes, Sort::IntegralCounter }
define_metric! { "delicious.feed.failures", delicious_feed_failures, Sort::IntegralCounter }

/// `/users/{username}/feed` handler-- retrieve an Atom feed of a user's public posts
pub async fn atom_feed(
    State(state): State<Arc<Indielinks>>,
    axum::extract::Path(username): axum::extract::Path<Username>,
    Query(request): Query<FeedRequest>,
) -> axum::response::Response {
    // As per usual, fit as many fallible operations as possible in here. Return the response body.
    // Content-Type header will be set in a layer applied in `make_router()`, below.
    async fn feed1(
        request: &FeedRequest,
        storage: &(dyn StorageBackend + Send + Sync),
        username: &Username,
        origin: &Origin,
    ) -> Result<Vec<u8>> {
        let user = user_for_username(storage, username)
            .await
            .context(UserSnafu {
                username: username.clone(),
            })?;

        let tags = UpToThree::new(parse_tag_parameter(&request.tags).context(
            TagParameterSnafu {
                parameter: request.tags.clone(),
            },
        )?)
        .context(NoMoreThanThreeTagsSnafu)?;

        let posts = storage
            .get_all_posts(
                &user,
                &tags,
                &DateRange::None,
                request.unread.unwrap_or(true),
            )
            .await
            .context(AllPostsSnafu)?
            .try_filter(|post| future::ready(post.public()))
            .take(request.num.unwrap_or(32))
            .try_collect::<Vec<_>>()
            .await
            .context(AllPostsSnafu)?;

        feed_from_posts(posts, username, tags, origin)
            .context(FeedSnafu)?
            .write_to(Vec::new())
            .context(FeedWriteSnafu)
    }

    match feed1(&request, state.storage.as_ref(), &username, &state.origin).await {
        Ok(body) => {
            // It would be useful to tag this metric by "username", so as to be able to tease-out
            // problematic users when the underlying metric is, overall, behaving well. Regrettably,
            // each *value* for a tag creates a new metric series in AWS CloudWatch, leading to a
            // geometric explosion in costs.
            delicious_feed_successes.add(1, &[]);
            (StatusCode::OK, body).into_response()
        }
        Err(err) => handle_err(err, delicious_feed_failures.deref()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           Public API                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Return a [Router] handling all ActivityPub-related activity
pub fn make_router(state: Arc<Indielinks>) -> Router<Arc<Indielinks>> {
    let allow_headers = [
        CONTENT_TYPE,
        http::header::USER_AGENT,
        http::header::REFERER,
        http::header::AUTHORIZATION,
    ];
    let allow_origin = state
        .allowed_origins
        .iter()
        .map(|o| o.to_string().parse().unwrap())
        .collect::<Vec<HeaderValue>>();

    Router::new()
        .route(
            "/inbox",
            post(shared_inbox)
                .route_layer(middleware::from_fn_with_state(
                    state.clone(),
                    require_signature,
                ))
                // Be sure to place this last, to ensure the request is logged even if authn fails
                .route_layer(middleware::from_fn(log_request)),
        )
        .route(
            "/users/{username}",
            get(actor).route_layer(middleware::from_fn_with_state(
                state.clone(),
                verify_signature,
            )),
        )
        .route(
            "/users/{username}/inbox",
            post(inbox).route_layer(middleware::from_fn_with_state(
                state.clone(),
                require_signature,
            )),
        )
        .route(
            "/users/{username}/outbox",
            get(outbox).route_layer(middleware::from_fn_with_state(
                state.clone(),
                verify_signature,
            )),
        )
        .route(
            "/users/{username}/followers",
            get(followers)
                .route_layer(middleware::from_fn_with_state(
                    state.clone(),
                    verify_signature,
                ))
                .layer(mk_cors(
                    false,
                    allow_headers.clone(),
                    [Method::GET],
                    allow_origin.clone(),
                )),
        )
        .route(
            "/users/{username}/following",
            get(following)
                .route_layer(middleware::from_fn_with_state(
                    state.clone(),
                    verify_signature,
                ))
                .layer(mk_cors(
                    false,
                    allow_headers.clone(),
                    [Method::GET],
                    allow_origin.clone(),
                )),
        )
        .route(
            "/users/{username}/posts/{postid}",
            get(get_post).route_layer(middleware::from_fn_with_state(
                state.clone(),
                verify_signature,
            )),
        )
        .route(
            "/users/{username}/posts/{postid}/replies",
            get(get_post_replies).route_layer(middleware::from_fn_with_state(
                state.clone(),
                verify_signature,
            )),
        )
        .route(
            "/users/{username}/feed",
            get(atom_feed).route_layer(SetResponseHeaderLayer::overriding(
                CONTENT_TYPE,
                HeaderValue::from_static("application/atom+xml"),
            )),
        )
        .route("/actor", get(instance_actor))
        .with_state(state)
}
