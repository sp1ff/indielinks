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

//! # ap-resolution
//!
//! [ActivityPub] entity resolution service.
//!
//! [ActivityPub]: https://www.w3.org/TR/activitypub/
//!
//! # Introduction
//!
//! [indielinks](crate) frequently needs to resolve an [ActivityPub] identifier (i.e. an URL naming
//! some AP entity) to either the entire entity (a [Note], say), or to some attribute of that entity
//! (given an URL naming an [Actor], return the  location of the actor's inbox, say). So as to avoid
//! excessive, unecessary network round trips, I've setup a caching service, built on top of the
//! [Cache] mechanism.

use std::sync::Arc;

use bytes::Bytes;
use either::Either;
use futures::FutureExt;
use http::{self, method::Method};
use snafu::{Backtrace, IntoError, OptionExt, ResultExt, Snafu};
use tap::{Pipe, Tap};
use tracing::debug;
use url::Url;
use uuid::Uuid;

use indielinks_shared::{
    acct::Account,
    entities::{UserPrivateKey, Username},
    origin::Origin,
};

use indielinks_cache::{cache::Cache, network::ClientFactory};

use crate::{
    ap_entities::{
        ap_request, username_and_postid_from_url, username_from_url, Actor, KeyIdResponse, Note,
        PublicKey, WebfingerResponse,
    },
    cache::{GrpcClient, GrpcClientFactory},
    entities::User,
    storage::{get_note, user_for_username, user_for_username1, Backend as StorageBackend},
};

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       module Error type                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum Error<FC: indielinks_cache::network::Client + 'static = GrpcClient>
where
    FC::ErrorType: std::error::Error + std::fmt::Debug + 'static,
{
    #[snafu(display("failed to produce an ActivityPub Actor from a User"))]
    Actor { source: crate::ap_entities::Error },
    #[snafu(display("failed sending an ActivityPub request"))]
    Ap { source: crate::ap_entities::Error },
    #[snafu(display("failed making a Grpc call"))]
    Grpc {
        source: indielinks_cache::cache::Error<FC>,
    },
    #[snafu(display("the handle username {username} isn't a valid indielinks username"))]
    Handle {
        username: indielinks_shared::acct::Username,
        #[snafu(source(from(indielinks_shared::entities::Error, Box::new)))]
        source: Box<indielinks_shared::entities::Error>,
    },
    #[snafu(display("mismatch between keyId {} and actor's keyId {}", key_id.as_str(), actor_key_id.as_str()))]
    KeyNotMatching {
        actor_key_id: Box<Url>,
        key_id: Box<Url>,
    },
    #[snafu(display("no 'self' Link from a webfinger"))]
    NoSelf { backtrace: Backtrace },
    #[snafu(display("the 'self' Link from a webfinger has no href"))]
    NoSelfHref { backtrace: Backtrace },
    #[snafu(display("failed to lookup Note {postid}"))]
    Note {
        postid: Uuid,
        source: crate::storage::Error,
    },
    #[snafu(display("failed to form a PublicKey for {username}"))]
    PublicKey {
        username: indielinks_shared::entities::Username,
        #[snafu(source(from(crate::ap_entities::Error, Box::new)))]
        source: Box<crate::ap_entities::Error>,
    },
    #[snafu(display("failed to format an URL"))]
    Url {
        source: url::ParseError,
        backtrace: Backtrace,
    },
    #[snafu(display("failed to find a user named {username}"))]
    User {
        username: Username,
        source: crate::storage::Error,
    },
    #[snafu(display("failed to parse an indielinks username from {}", url.as_str()))]
    Username {
        url: Url,
        #[snafu(source(from(crate::ap_entities::Error, Box::new)))]
        source: Box<crate::ap_entities::Error>,
    },
    #[snafu(display("failed to parse an indielinks username and post ID from {}", url.as_str()))]
    UsernameAndPostId {
        url: Url,
        #[snafu(source(from(crate::ap_entities::Error, Box::new)))]
        source: Box<crate::ap_entities::Error>,
    },
}

type Result<T, FC = GrpcClient> = std::result::Result<T, Error<FC>>;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                    ActivityPub entity cache                                    //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// The [indielinks](crate) [ActivityPub] resolution cache
///
/// [ActivityPub]: https://www.w3.org/TR/activitypub/
// There will presumably only ever be one instance of this type in a given process, but enforcing
// singleton semantics is messy, and IMO is now understood as an anti-pattern.
#[derive(Clone)]
pub struct ApResolver<F: ClientFactory = GrpcClientFactory, C = crate::client_types::ClientType> {
    /// The origin for this [indielinks] instance (used to form AP key identifiers)
    origin: Origin,
    client: C,
    storage: Arc<dyn StorageBackend + Send + Sync>,
    // We need to share ownership of each cache with the GRPC server; this list will grow
    // substantially
    actors: Arc<Cache<F, Url, Actor>>,
    notes: Arc<Cache<F, Url, Note>>,
    handles: Arc<Cache<F, Account, Actor>>,
    public_keys: Arc<Cache<F, Url, PublicKey>>,
}

#[derive(Clone, Debug)]
pub struct Metrics {
    pub actor_count: u64,
    pub note_count: u64,
    pub handle_count: u64,
    pub public_key_count: u64,
}

// A note on the API: I would of course prefer to return references to these various attributes;
// e.g. have something like:
//
// ```
// pub async actor_id_to_outbox(...) -> Result<&Url>
// ```
//
// The problem is, `ApResolver` under the hood works in terms of `Cache`-- a Raft cluster working
// together to implement a key/value cache. Since the underlying `Actor` may have been hosted on
// another node, we only have a temporary copy in our method, and so can't return a reference.
impl<F, C> ApResolver<F, C>
where
    F: ClientFactory + Send + Sync + Clone + 'static,
    F::CacheClient: Clone + Send + Sync + std::fmt::Debug + 'static,
    // `C` has to be `Clone`, because `ap_request()` requires a mutable reference-- we achieve
    // that by creating local clones & passing mutable references thereto
    C: tower::Service<http::Request<Bytes>, Response = http::Response<Bytes>> + Send + Clone,
    C::Error: std::error::Error + Send + Sync + 'static,
    C::Future: Send,
{
    pub fn new(
        origin: Origin,
        client: C,
        storage: Arc<dyn StorageBackend + Send + Sync>,
        actors: Arc<Cache<F, Url, Actor>>,
        notes: Arc<Cache<F, Url, Note>>,
        handles: Arc<Cache<F, Account, Actor>>,
        public_keys: Arc<Cache<F, Url, PublicKey>>,
    ) -> ApResolver<F, C> {
        ApResolver {
            origin,
            client,
            storage,
            actors,
            notes,
            handles,
            public_keys,
        }
    }

    pub async fn get_actor(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        actor_id: &Url,
    ) -> Result<Actor, F::CacheClient> {
        if let Some(actor) = self.actors.get(actor_id).await.context(GrpcSnafu)? {
            return Ok(actor);
        }

        let actor = self.fetch_actor(principal, actor_id).await?;

        self.actors
            .insert(actor_id.clone(), actor.clone())
            .await
            .context(GrpcSnafu)?;

        Ok(actor)
    }
    /// Given an AP "actor ID", retrieve the location of their inbox
    pub async fn actor_id_to_inbox(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        url: &Url,
    ) -> Result<Url, F::CacheClient> {
        let actor = self.get_actor(principal, url).await?;
        Ok(actor.inbox().clone())
    }
    /// Given an AP "actor ID", retrieve the location of their outbox
    pub async fn actor_id_to_outbox(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        url: &Url,
    ) -> Result<Option<Url>, F::CacheClient> {
        let actor = self.get_actor(principal, url).await?;
        Ok(actor.outbox().cloned())
    }
    /// Given an AP "actor ID", retrieve the location of their shared inbox
    pub async fn actor_id_to_shared_inbox(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        url: &Url,
    ) -> Result<Option<Url>, F::CacheClient> {
        let actor = self.get_actor(principal, url).await?;
        Ok(actor.shared_inbox().cloned())
    }
    /// Resolve an ActivityPub identifer naming a Note to that Note
    pub async fn note_id_to_note(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        url: &Url,
    ) -> Result<Note, F::CacheClient> {
        // Check the cache, first:
        if let Some(note) = self.notes.get(url).await.context(GrpcSnafu)? {
            debug!("Cache hit: {} :=> {note:?}", url.as_str());
            note
        } else {
            let note = if self.origin.matches_url(url) {
                debug!(
                    "Cache miss; however {} is hosted on this intance",
                    url.as_str()
                );

                let (username, postid) = username_and_postid_from_url(&self.origin, url)
                    .context(UsernameAndPostIdSnafu { url: url.clone() })?;
                get_note(&self.origin, self.storage.as_ref(), &username, &postid)
                    .await
                    .context(NoteSnafu { postid })?
            } else {
                ap_request(
                    &mut self.client.clone(),
                    &self.origin,
                    principal,
                    url,
                    Method::GET,
                    None,
                    &(),
                )
                .await
                .context(ApSnafu)?
            };

            self.notes
                .insert(url.clone(), note.clone())
                .await
                .context(GrpcSnafu)?;
            note
        }
        .pipe(Ok)
    }
    /// Enter a Note with a known ID into the cache
    pub async fn enter_note(&self, url: &Url, note: &Note) -> Result<(), F::CacheClient> {
        self.notes
            .insert(url.clone(), note.clone())
            .await
            .context(GrpcSnafu)
    }
    /// Retrieve some metrics about this resolver
    pub fn get_metrics(&self) -> Metrics {
        Metrics {
            actor_count: self.actors.count() as u64,
            note_count: self.notes.count() as u64,
            handle_count: self.handles.count() as u64,
            public_key_count: self.public_keys.count() as u64,
        }
    }
    /// Given a handle in the form of @username@instance, retrieve the corresponding Actor
    pub async fn handle_to_actor(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        handle: &Account,
    ) -> Result<Actor, F::CacheClient> {
        if let Some(actor) = self.handles.get(handle).await.context(GrpcSnafu)? {
            actor
        } else if self.origin.matches_host(handle.host()) {
            debug!(
                "ApResolver cache miss: {}. However this appears to be a local user.",
                handle
            );

            let username = Username::new(handle.user().as_ref()).context(HandleSnafu {
                username: handle.user().clone(),
            })?;
            let user = user_for_username(self.storage.as_ref(), &username)
                .await
                .context(UserSnafu {
                    username: username.clone(),
                })?;
            let actor = Actor::new(&user, &self.origin).context(ActorSnafu)?;

            self.handles
                .insert(handle.clone(), actor.clone())
                .await
                .context(GrpcSnafu)?;

            actor
        } else {
            // Cache miss-- webfinger this handle
            let mut url = Url::parse(&format!("https://{}/.well-known/webfinger", handle.host()))
                .context(UrlSnafu)?;
            url.query_pairs_mut()
                .append_pair("resource", &handle.to_uri());
            let response: WebfingerResponse = ap_request(
                &mut self.client.clone(),
                &self.origin,
                principal,
                &url,
                Method::GET,
                None,
                &(),
            )
            .await
            .context(ApSnafu)?;

            // Now, we expect a "self" link
            let url = response
                .links()
                .find(|link| link.is_rel() && link.is_activity_pub())
                .context(NoSelfSnafu)?
                .href()
                .context(NoSelfHrefSnafu)?;

            let actor = self.get_actor(principal, url).await?;

            self.handles
                .insert(handle.clone(), actor.clone())
                .await
                .context(GrpcSnafu)?;

            actor
        }
        .pipe(Ok)
    }
    /// Given an ActivityPub keyId, resolve it to a [PublicKey]
    ///
    /// Check the cache first (which may result in an intra-cluster call), and, failing that,
    /// attempt to resolve it by fetching the URL in accordance with the W3C Community Group Final
    /// Report "ActivityPub and HTTP Signatures" (which [see]).
    ///
    /// [see]: https://www.w3.org/community/reports/socialcg/CG-FINAL-apsig-20240607/#how-to-obtain-a-signature-s-public-key
    // This (first) implementation is chatty in terms of logging; once I develop some confidence in
    // it, I'll remove some log statments.
    pub async fn keyid_to_public_key(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        keyid: &Url,
    ) -> Result<PublicKey, F::CacheClient> {
        // Check the cache, first. Nb that we will use the full keyId, exactly as it's been provided
        // to us; i.e. if the keyId is "https://foo.com/bar#main-key", that will be the cache key,
        // despite that fact that we'll actually `GET` https://foo.com/bar if it's not there.
        if let Some(public_key) = self.public_keys.get(keyid).await.context(GrpcSnafu)? {
            debug!("keyid cache hit: {} maps to {public_key:?}", keyid.as_str());
            public_key
        } else {
            debug!("keyid cache miss: {} is not in cache", keyid.as_str());
            self.fetch_public_key(principal, keyid).await?
        }
        .pipe(Ok)
    }

    /// Refresh an Actor
    pub async fn refresh_actor(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        actor_id: &Url,
    ) -> Result<Actor, F::CacheClient> {
        debug!("refreshing actor {}", actor_id.as_str());

        let actor = self.fetch_actor(principal, actor_id).await?;

        self.actors
            .insert(actor_id.clone(), actor.clone())
            .await
            .context(GrpcSnafu)?;

        Ok(actor)
    }

    /// Refresh a public key
    pub async fn refresh_public_key(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        key_id: &Url,
    ) -> Result<PublicKey, F::CacheClient> {
        debug!("refreshing keyid {}", key_id.as_str());
        let public_key = self.fetch_public_key(principal, key_id).await?;
        self.public_keys
            .insert(key_id.clone(), public_key.clone())
            .await
            .context(GrpcSnafu)?;
        Ok(public_key)
    }

    // Core "fetch" logic: just get the requested `Actor` and return it; don't touch the underlying
    // cache.
    async fn fetch_actor(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        actor_id: &Url,
    ) -> Result<Actor, F::CacheClient> {
        if self.origin.matches_url(actor_id) {
            // It's an Actor hosted on *this* instance: skip the HTTP hop & just grab it from
            // storage.
            debug!(
                "fetching actor {}; they appear to be local",
                actor_id.as_str()
            );

            let username = username_from_url(&self.origin, actor_id).context(UsernameSnafu {
                url: actor_id.clone(),
            })?;
            let user = user_for_username(self.storage.as_ref(), &username)
                .await
                .context(UserSnafu {
                    username: username.clone(),
                })?;
            Actor::new(&user, &self.origin).context(ActorSnafu)
        } else {
            debug!(
                "fetching actor {}; this will require an HTTP call",
                actor_id.as_str()
            );
            ap_request(
                &mut self.client.clone(),
                &self.origin,
                principal,
                actor_id,
                Method::GET,
                None,
                &(),
            )
            .await
            .context(ApSnafu)
        }
    }

    // Core "fetch" logic for public keys: just fetch the public key named by `keyid`-- don't touch
    // our cache
    //
    // It seems regrettable to me that the logic for a non-trivial tast key key ID resolution is
    // documented in the comments for a private method, but here we are. Perhaps I'll move this
    // somewhere more prominent when I'm done, and leave a link here.
    //
    // # Overview
    //
    // The governing document seems to be
    // <https://www.w3.org/community/reports/socialcg/CG-FINAL-apsig-20240607/#how-to-obtain-a-signature-s-public-key>
    // which is described as a "W3C Community Group Final Report". In reality, of course, the
    // governing spec is the observed behavior of ActivityPub instances with which you want to
    // federate.
    //
    // # The Algorithm
    //
    // This is the algorithm contained in the above document, annotated with what I've found in the
    // wild.
    //
    // 1. extract the signature's keyId parameter, which should be an URL (and, in practice, that's
    // all I've seen)
    //
    // 2. we cache public keys by the keyId exactly as it's given in the request signature; so, e.g,
    // if the keyId is http://foo.org/users/bar#main-key, we retain the fragment
    //
    // 3. if we're resolving a keyId, and it's not cached, we fetch it, discarding the fragment, if
    // any (so, to continue the example in step 2, we would GET https://foo.org/users/bar)
    //
    // 4. we expect either an `Actor` or a `Key` to come back, and here's where things get
    // interesting. GoToSocial instead returns a "stubbed" `Actor`-- a JSON-LD document that *looks*
    // like an `Actor`, but contains far fewer fields than one would expect (since *all* fields are
    // optional in ActivityPub, I can't accurately state that it's not an `Actor`, just that it
    // would break most implementations in the field that expect an `Actor`. Ah: ActivityPub!)
    //
    // This behavior is documented here:
    // <https://docs.gotosocial.org/en/latest/federation/http_signatures/>, where they admit "this
    // may change in future as it is not compliant and causes issues. Tracked in this issue." The
    // referenced issue is at <https://codeberg.org/superseriousbusiness/gotosocial/issues/1186>,
    // where the consensus seems to be returning a Key, but at the time of this writing, it remains
    // open.
    //
    // This implementation will handle any of those three entities coming back (that is, a
    // full-blown `Actor`, a `Key`, and a GoToSocial-style "stubbed" `Actor`).
    //
    // 5. if we have a `Key`, the spec says to "use its controller or owner property as the new key
    // id...". In the field, I've only ever seen "owner" (to date), so that's what I use here. This
    // implementation resolves that to the (presumably full-blown) `Actor`
    //
    // 6. otherwise, fail-- this implementation will reject the request with a 412 Unprocessable Entity
    //
    // 7. we now have an `Actor` (full or stubbed); we want to resolve keyId *through the `Actor`*.
    // Again quoting the spec: "It may be a compacted id, or an expanded object, or a list of ids or
    // objects." I have only ever seen the full field, and I don't want to spend the effort
    // supporting the other forms until I can actually *see* them to know the format (ActivtyPub
    // specifications being, on the whole, useless for this).
    //
    // 8. finally, check that the key resolved in step 7 has an identifier identical to keyId
    //
    // # Implementation Notes
    //
    // This implementation is chatty in terms of logging; as I gain confidence, I'll dial that down.
    //
    // I *think* this was the commit in which Pleroma addressed this (?):
    // <https://git.pleroma.social/pleroma/pleroma/commit/f8afba95b20670b5d6e93896ccd27bb3fca003a2>
    //
    // Other implementations:
    //
    // - Javascript: https://www.npmjs.com/package/fedi-get-key
    // - Javascript: https://jsr.io/@fedify/fedify/doc/sig
    // - Rust: https://docs.rs/solid-pod-rs-activitypub/0.4.0-alpha.2/solid_pod_rs_activitypub/
    async fn fetch_public_key(
        &self,
        principal: Either<&User, &UserPrivateKey>,
        keyid: &Url,
    ) -> Result<PublicKey, F::CacheClient> {
        debug!("resolving keyId {}", keyid.as_str());

        // First, short-circuit requests for local public keys:
        if self.origin.matches_url(keyid) {
            debug!("this user is on this instance; retrieve the public key locally");

            username_from_url(&self.origin, keyid)
                .context(UsernameSnafu { url: keyid.clone() })?
                .pipe(|name| {
                    user_for_username1(self.storage.as_ref(), name.clone())
                        // pass the `Username` along to be able to form the `Error` variant, below
                        .map(|result| result.map_err(|err| (name, err)))
                })
                .await
                .map_err(|(username, err)| UserSnafu { username }.into_error(err))?
                .pipe(|user| {
                    PublicKey::new(&user, &self.origin).context(PublicKeySnafu {
                        username: user.username(),
                    })
                })
        } else {
            let url = keyid.clone().tap_mut(|u| u.set_fragment(None));
            debug!("GETting {}", url.as_str());
            // This is the interesting case, because we don't know a priori what will come back.
            // We can, at the time of this writing, handle the following:
            //
            // 1. an `Actor` instance: this is the usual case
            // 2. a `Key` instance, which some apps serve at a dedicated,
            // non-signature-validated endpoint
            // 3. a "stubbed" `Actor`, which is what GoToSocial does
            let actor = match ap_request(
                &mut self.client.clone(),
                &self.origin,
                principal,
                &url,
                Method::GET,
                None,
                &(),
            )
            .await
            .context(ApSnafu)?
            {
                KeyIdResponse::Actor(actor) => {
                    debug!("retrieved an Actor");
                    *actor
                }
                KeyIdResponse::Key(public_key) => {
                    // From the spec: "use its controller or owner property as the new key id,
                    // jump back to [fetching the actor], and repeat"
                    debug!("retrieved a Key; fetching the owner");
                    self.get_actor(principal, public_key.owner()).await?
                }
                KeyIdResponse::Stub(stub) => {
                    // "[federating servers] should use the owner field of the public key to
                    // further dereference the full version of the Actor, using a signed GET
                    // request."-- GoToSocial docs
                    debug!("retrieved a GoToSocial-style stubbed actor");
                    self.get_actor(principal, stub.public_key.owner()).await?
                }
            };

            // Guard against request forgery: an attacker (call him "mallory") could craft a
            // request, signed with his private key, with a key ID naming a document in his control.
            // That document could be a legit Actor, but naming SOMEONE ELSE (call her "alice").
            // Let's check that the returned Actor ID matches that in the key ID:

            // Now: per the spec: "It may be a compacted id, or an expanded object, or a list of
            // ids or objects. If it's a list, find the one whose id matches the original keyId.
            // If it's an id, fetch it from your local cache, or if necessary over the network."
            // At the time of this writing, we only handle the "expanded object" form of a
            // single public key. I'm open to supporting the other formats, but I have yet to
            // see them in the wild, and I don't want to spend time coding them up until I see
            // what form they actually take (ah-- ActivityPub!)

            // And "Check that this key object's id matches the original keyId from step 1,
            // including fragments (if any) and converted to absolute URIs. If they don't match,
            // return a key not matching error."

            if actor.public_key().id() != keyid {
                return Err(KeyNotMatchingSnafu {
                    actor_key_id: actor.public_key().id().clone(),
                    key_id: keyid.clone(),
                }
                .build());
            }

            Ok(actor.public_key().clone())
        }
    }
}

#[cfg(test)]
mod test {
    use std::{
        collections::{HashMap, HashSet},
        convert::Infallible,
        future::{ready, Ready},
        result::Result as StdResult,
        sync::{Arc, Mutex},
        task::Poll,
    };

    use crate::{
        entities::{
            FollowId, Follower, Following, IncomingLike, IncomingLikeReplyShare, IncomingReply,
            IncomingShare, LikeReplyShare, OutgoingLike, OutgoingReply, OutgoingShare,
        },
        storage::{self, Backend, Counts, DateRange},
        util::UpToThree,
    };
    use async_trait::async_trait;
    use bytes::Bytes;
    use chrono::{DateTime, Utc};
    use either::Either::Right;
    use futures::stream::BoxStream;
    use indielinks_cache::{
        network::null_client::NullClientFactory,
        raft::{make_shared_cache_node, InMemoryBackend},
    };
    use indielinks_shared::{
        api::CleanupTasksRequest,
        entities::{generate_rsa_keypair, Post, PostDay, PostId, StorUrl, Tagname, UserId},
        instance_state::InstanceStateV0,
        known_good,
        nonempty_string::NonEmptyString,
        origin::{Host, Protocol, RegName},
    };
    use uuid::Uuid;

    use super::*;

    /// Canned-response HTTP client for use in unit tests.
    ///
    /// Each entry is consumed on first use via `remove()`; a second request for the same URL
    /// returns 404. This enforces that the cache is working: if `ApResolver` hits the mock twice
    /// for the same URL, the test fails rather than silently succeeding.
    #[derive(Clone, Debug)]
    struct MockHttpClient {
        responses: HashMap<String, http::Response<Bytes>>,
        request_count: Arc<Mutex<usize>>,
    }

    impl MockHttpClient {
        fn new(entries: impl IntoIterator<Item = (String, http::Response<Bytes>)>) -> Self {
            Self {
                responses: entries.into_iter().collect(),
                request_count: Arc::new(Mutex::new(0)),
            }
        }
    }

    impl tower::Service<http::Request<Bytes>> for MockHttpClient {
        type Response = http::Response<Bytes>;
        type Error = Infallible;
        type Future = Ready<std::result::Result<Self::Response, Self::Error>>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<Bytes>) -> Self::Future {
            *self.request_count.lock().expect("Test lock poisoned") += 1;
            let rsp = self
                .responses
                .remove(&req.uri().to_string())
                .unwrap_or_else(|| {
                    http::Response::builder()
                        .status(404)
                        .body(Bytes::new())
                        .unwrap()
                });
            ready(Ok(rsp))
        }
    }

    // An `unimplemented!()` storage backend for unit testing purposes. This is fine as things stand
    // at the time of this writing, since none of the unit tests exercise a code path that requires
    // it... which is probably not great.
    struct TestBackend;

    #[async_trait]
    impl Backend for TestBackend {
        async fn add_follower(
            &self,
            _user: &User,
            _follower: &StorUrl,
        ) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn add_following(
            &self,
            _user: &User,
            _following: &StorUrl,
            _id: &FollowId,
        ) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn add_outgoing_like(&self, _like: &OutgoingLike) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn add_outgoing_reply(
            &self,
            _reply: &OutgoingReply,
        ) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn add_outgoing_share(
            &self,
            _share: &OutgoingShare,
        ) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn add_post_like(&self, _reply: &IncomingLike) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        #[allow(clippy::too_many_arguments)]
        async fn add_post(
            &self,
            _user: &User,
            _replace: bool,
            _uri: &Url,
            _id: &PostId,
            _title: &str,
            _dt: &DateTime<Utc>,
            _notes: Option<&NonEmptyString>,
            _shared: bool,
            _to_read: bool,
            _tags: &HashSet<Tagname>,
        ) -> StdResult<bool, storage::Error> {
            unreachable!()
        }
        async fn add_post_reply(&self, _reply: &IncomingReply) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn add_post_share(&self, _share: &IncomingShare) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn add_user(&self, _user: &User) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn cleanup_tasks(
            &self,
            _request: &CleanupTasksRequest,
        ) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn confirm_following(
            &self,
            _user: &User,
            _following: &StorUrl,
        ) -> StdResult<bool, storage::Error> {
            unreachable!()
        }
        async fn counts(&self) -> StdResult<Counts, storage::Error> {
            unreachable!()
        }
        async fn delete_post(
            &self,
            _user: &User,
            _url: &StorUrl,
        ) -> StdResult<bool, storage::Error> {
            unreachable!()
        }
        async fn delete_tag(&self, _user: &User, _tag: &Tagname) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn followers_for_actor(
            &self,
            _actor_id: &StorUrl,
        ) -> StdResult<BoxStream<'static, StdResult<Following, storage::Error>>, storage::Error>
        {
            unreachable!()
        }
        async fn get_all_likes_replies_and_shares(
            &self,
            _user: &User,
        ) -> StdResult<BoxStream<'static, StdResult<LikeReplyShare, storage::Error>>, storage::Error>
        {
            unreachable!()
        }
        // I considered using `TryStream`, but not sure I see the advantage, yet. Also, there's no handy
        // type alias `BoxTryStream` (tho of course I could define it)
        async fn get_followers<'a>(
            &'a self,
            _user: &User,
        ) -> StdResult<BoxStream<'a, StdResult<Follower, storage::Error>>, storage::Error> {
            unreachable!()
        }
        async fn get_following<'a>(
            &'a self,
            _user: &User,
        ) -> StdResult<BoxStream<'a, StdResult<Following, storage::Error>>, storage::Error>
        {
            unreachable!()
        }
        async fn get_like_reply_share(
            &self,
            _id: &Uuid,
        ) -> StdResult<Option<LikeReplyShare>, storage::Error> {
            unreachable!()
        }
        async fn get_likes_replies_shares(
            &self,
            _id: &Uuid,
        ) -> StdResult<
            BoxStream<'static, StdResult<IncomingLikeReplyShare, storage::Error>>,
            storage::Error,
        > {
            unreachable!()
        }
        async fn get_post(
            &self,
            _userid: &UserId,
            _uri: &StorUrl,
        ) -> StdResult<Option<Post>, storage::Error> {
            unreachable!()
        }
        async fn get_post_by_id(&self, _id: &PostId) -> StdResult<Option<Post>, storage::Error> {
            unreachable!()
        }
        async fn get_posts(
            &self,
            _user: &User,
            _tags: &UpToThree<Tagname>,
            _day: &PostDay,
            _uri: &Option<StorUrl>,
        ) -> StdResult<Vec<Post>, storage::Error> {
            unreachable!()
        }
        async fn get_posts_by_day(
            &self,
            _user: &User,
            _tags: &UpToThree<Tagname>,
        ) -> StdResult<Vec<(PostDay, usize)>, storage::Error> {
            unreachable!()
        }
        async fn get_all_posts(
            &self,
            _user: &User,
            _tags: &UpToThree<Tagname>,
            _dates: &DateRange,
            _unread: bool,
        ) -> StdResult<BoxStream<'static, StdResult<Post, storage::Error>>, storage::Error>
        {
            unreachable!()
        }
        async fn get_recent_posts(
            &self,
            _user: &User,
            _tags: &UpToThree<Tagname>,
            _count: usize,
        ) -> StdResult<Vec<Post>, storage::Error> {
            unreachable!()
        }
        async fn get_tag_cloud(
            &self,
            _user: &User,
        ) -> StdResult<HashMap<Tagname, usize>, storage::Error> {
            unreachable!()
        }
        async fn get_user_by_id(&self, _id: &UserId) -> StdResult<Option<User>, storage::Error> {
            unreachable!()
        }
        async fn rename_tag(
            &self,
            _user: &User,
            _from: &Tagname,
            _to: &Tagname,
        ) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn update_user_api_keys(&self, _user: &User) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn update_user_password_hash(&self, _user: &User) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn update_user_profile(&self, _user: &User) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn update_user_post_times(
            &self,
            _user: &User,
            _dt: &DateTime<Utc>,
        ) -> StdResult<(), storage::Error> {
            unreachable!()
        }
        async fn user_for_name(&self, _name: &str) -> StdResult<Option<User>, storage::Error> {
            unreachable!()
        }
        async fn validate_schema_version(
            &self,
            _schema_version: u32,
        ) -> StdResult<InstanceStateV0, storage::Error> {
            unreachable!()
        }
    }

    async fn make_resolver(
        client: MockHttpClient,
    ) -> ApResolver<NullClientFactory, MockHttpClient> {
        let cache_node = make_shared_cache_node::<NullClientFactory>(
            Arc::new(InMemoryBackend::default()),
            &Default::default(),
            NullClientFactory,
        )
        .await
        .unwrap();
        cache_node
            .write()
            .await
            .initialize([(0, Default::default())], vec![])
            .await
            .unwrap();
        let actors = Arc::new(Cache::new(0, cache_node.clone()));
        let notes = Arc::new(Cache::new(1, cache_node.clone()));
        let handles = Arc::new(Cache::new(2, cache_node.clone()));
        let public_keys = Arc::new(Cache::new(3, cache_node));
        let origin: Origin = (
            Protocol::Http,
            Host::RegName(RegName::new("localhost").unwrap()),
            1234u16,
        )
            .into();
        ApResolver::new(
            origin,
            client,
            Arc::new(TestBackend),
            actors,
            notes,
            handles,
            public_keys,
        )
    }

    fn actor_response() -> http::Response<Bytes> {
        http::Response::builder()
            .status(200)
            .body(Bytes::from(TEST_ACTOR_DOCUMENT))
            .unwrap()
    }

    #[tokio::test]
    async fn test_actor_operations() {
        let actor_url = "https://indieweb.social/users/sp1ff";
        let client = MockHttpClient::new([(actor_url.to_string(), actor_response())]);
        let resolver = make_resolver(client).await;

        let (_, private_key) = generate_rsa_keypair().unwrap();
        let actor = known_good!(Url::parse(actor_url));

        let inbox = resolver
            .actor_id_to_inbox(Right(&private_key), &actor)
            .await
            .expect("Failed to retrieve actor inbox");
        let golden = known_good!(Url::parse("https://indieweb.social/users/sp1ff/inbox"));
        assert_eq!(inbox, golden);

        // Second call must hit the cache (mock entry already consumed).
        let inbox2 = resolver
            .actor_id_to_inbox(Right(&private_key), &actor)
            .await
            .expect("Failed to retrieve actor inbox on second call");
        assert_eq!(inbox2, golden);

        // What the hekc-- I'm here
        let outbox = resolver
            .actor_id_to_outbox(Right(&private_key), &actor)
            .await
            .expect("Failed to retrieve outbox with no network call");
        assert_eq!(
            outbox,
            Some(known_good!(Url::parse(
                "https://indieweb.social/users/sp1ff/outbox"
            ))),
        );
        let shared_inbox = resolver
            .actor_id_to_shared_inbox(Right(&private_key), &actor)
            .await
            .expect("Failed to retrieve shared inbox with no network call")
            .expect("Missing the shared inbox");
        assert_eq!(
            shared_inbox,
            known_good!(Url::parse("https://indieweb.social/inbox")),
        );

        // Now, we _should_ have the Actor in-cache, so this should work, too
        let actor = resolver
            .get_actor(Right(&private_key), &actor)
            .await
            .expect("Failed to retrieve the actor");
        assert_eq!(actor.id().as_str(), "https://indieweb.social/users/sp1ff");
    }

    #[tokio::test]
    async fn test_note_id_to_note_caches_http_response() {
        let note_id = known_good!(Url::parse("https://remote.example/notes/1"));
        let document = serde_json::json!({
            "@context": "https://www.w3.org/ns/activitystreams",
            "type": "Note",
            "id": note_id.as_str(),
            "published": "2026-01-01T00:00:00Z",
            "attributedTo": "https://remote.example/users/alice",
            "to": ["https://www.w3.org/ns/activitystreams#Public"],
            "cc": [],
            "content": "<p>A cached note.</p>",
            "replies": {
                "id": "https://remote.example/notes/1/replies",
                "totalItems": 0
            }
        });
        let response = http::Response::builder()
            .status(200)
            .body(Bytes::from(document.to_string()))
            .expect("the mock Note response should build");
        let client = MockHttpClient::new([(note_id.to_string(), response)]);
        let resolver = make_resolver(client).await;
        let (_, private_key) =
            generate_rsa_keypair().expect("the signing key pair should generate");

        let note = resolver
            .note_id_to_note(Right(&private_key), &note_id)
            .await
            .expect("the first lookup should retrieve the Note over HTTP");
        assert_eq!(note.id(), &note_id);
        assert_eq!(
            *resolver.client.request_count.lock().expect("Poisoned (1)"),
            1,
            "the first lookup should make one HTTP request"
        );

        let cached_note = resolver
            .note_id_to_note(Right(&private_key), &note_id)
            .await;
        assert_eq!(
            *resolver.client.request_count.lock().expect("Poisoned (2)"),
            1,
            "the second lookup should use the cache without another HTTP request"
        );
        assert_eq!(
            cached_note.expect("the second lookup should retrieve the cached Note"),
            note
        );
    }

    #[tokio::test]
    async fn test_handle_to_actor() {
        let actor_url = "https://indieweb.social/users/sp1ff";
        let webfinger_url =
            "https://indieweb.social/.well-known/webfinger?resource=acct%3Asp1ff%40indieweb.social";

        let client = MockHttpClient::new([
            (
                webfinger_url.to_string(),
                http::Response::builder()
                    .status(200)
                    .body(Bytes::from(TEST_WEBFINGER_DOCUMENT))
                    .unwrap(),
            ),
            (actor_url.to_string(), actor_response()),
        ]);
        let resolver = make_resolver(client).await;

        let (_, private_key) = generate_rsa_keypair().unwrap();
        let handle: Account = known_good!("sp1ff@indieweb.social".parse());

        let actor = resolver
            .handle_to_actor(Right(&private_key), &handle)
            .await
            .expect("Failed to resolve handle to ctor");
        assert_eq!(actor.id().as_str(), "https://indieweb.social/users/sp1ff");

        // Should be in-cache
        let actor2 = resolver
            .handle_to_actor(Right(&private_key), &handle)
            .await
            .expect("Failed to resolve handle to actor (second call)");
        assert_eq!(actor2.id().as_str(), "https://indieweb.social/users/sp1ff");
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

    static TEST_WEBFINGER_DOCUMENT: &str = r#"{
    "subject":"acct:sp1ff@indieweb.social",
    "aliases":["https://indieweb.social/users/sp1ff"],
    "links":[
        {
            "rel":"self",
            "type":"application/activity+json",
            "href":"https://indieweb.social/users/sp1ff"
        }
    ]
}"#;

    fn actor_response_with_id(id: &str) -> http::Response<Bytes> {
        let body = format!(
            "{{\"@context\":[\"https://www.w3.org/ns/activitystreams\"],\"id\":\"{0}\",\"type\":\"Person\",\"inbox\":\"{0}/inbox\",\"outbox\":\"{0}/outbox\",\"preferredUsername\":\"juliet\",\"publicKey\":{{\"id\":\"{0}#main-key\",\"owner\":\"{0}\",\"publicKeyPem\":\"-----BEGIN PUBLIC KEY----- MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvT9wAaYPOvFLUU0eqMlz RI0ze26hkCYcYdwF3+CM986TmOEUhdQCRAQi4GruqPe6AIK9H4OjftnVbJ8B6Bwc ocIkAM4H7uk2nafcH6lVMvA2LeRQ40gY72D8n+8k1a5bZAl36Dq95uUolKsX6xq/ MnDs3N23YdNEAtIoSWGYWJGLhc0hZ/j1rmowlSTzRanpC+JhUMrG6/av9OSSoc7Y lJkG38TrPP/zPmWAUN3YYFrNR9+KlthKkBiE+ixRxMEz6WUT8m9s8zNOXfY1AgWo OBt7VRgdJucWZKvh53QLkbFN5Q7lYEAENvt2ZCNPTmrDXmtJ631J6+V8sVmR4mzf cwIDAQAB -----END PUBLIC KEY----- \"}}}}",
            id
        );
        http::Response::builder()
            .status(200)
            .body(Bytes::from(body))
            .unwrap()
    }

    static TEST_ENCODED_WEBFINGER_DOCUMENT: &str = r#"{
    "subject":"acct:juliet%40capulet.example@shoppingsite.example",
    "aliases":["https://shoppingsite.example/users/juliet"],
    "links":[
        {
            "rel":"self",
            "type":"application/activity+json",
            "href":"https://shoppingsite.example/users/juliet"
        }
    ]
}"#;

    #[tokio::test]
    async fn test_handle_to_actor_with_encoded_username() {
        let actor_url = "https://shoppingsite.example/users/juliet";
        // handle.to_uri() = "acct:juliet%40capulet.example@shoppingsite.example"
        // After query_pairs_mut encoding: resource=acct%3Ajuliet%2540capulet.example%40shoppingsite.example
        let webfinger_url = "https://shoppingsite.example/.well-known/webfinger?resource=acct%3Ajuliet%2540capulet.example%40shoppingsite.example";

        let client = MockHttpClient::new([
            (
                webfinger_url.to_string(),
                http::Response::builder()
                    .status(200)
                    .body(Bytes::from(TEST_ENCODED_WEBFINGER_DOCUMENT))
                    .unwrap(),
            ),
            (actor_url.to_string(), actor_response_with_id(actor_url)),
        ]);
        let resolver = make_resolver(client).await;

        let (_, private_key) = generate_rsa_keypair().unwrap();
        let handle: Account =
            Account::from_uri("acct:juliet%40capulet.example@shoppingsite.example").unwrap();

        let actor = resolver
            .handle_to_actor(Right(&private_key), &handle)
            .await
            .expect("Failed to resolve handle with encoded username to actor");
        assert_eq!(actor.id().as_str(), actor_url);

        // Second call should hit the cache
        let actor2 = resolver
            .handle_to_actor(Right(&private_key), &handle)
            .await
            .expect("Failed on second call");
        assert_eq!(actor2.id().as_str(), actor_url);
    }
}
