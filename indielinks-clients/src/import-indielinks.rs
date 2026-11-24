// Copyright (C) 2026 Michael Herstine <sp1ff@pobox.com>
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

//! # indielinks imports

use std::{
    fs::File,
    path::{Path, PathBuf},
    result::Result as StdResult,
};

use futures::{stream::iter, StreamExt};
use itertools::Itertools;
use secrecy::SecretString;
use serde_json::from_reader;
use snafu::{prelude::*, Backtrace};
use tap::Pipe;
use tower::Service;

use indielinks_shared::{
    api::{PostAddReq, PostsAllRsp},
    entities::Post,
    nonempty_string::{Empty, NonEmptyString},
    origin::Origin,
};
use url::Url;

use crate::{import::import_post, service::RequestBody};

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       module Error type                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum Error {
    #[snafu(display("failed to deserialize the input file"))]
    Deserialize {
        source: serde_json::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("encountered a post with an empty title: {url}"))]
    EmptyTitle {
        url: Url,
        source: Empty,
        backtrace: Backtrace,
    },
    #[snafu(display("failed to open {input_file:?}"))]
    File {
        input_file: PathBuf,
        source: std::io::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("failed to add a post to the target indielinks instance"))]
    Import { source: crate::import::Error },
}

pub type Result<T> = StdResult<T, Error>;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           utilities                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

fn try_from_post(value: Post) -> Result<PostAddReq> {
    Ok(PostAddReq {
        url: value.url().clone().into(),
        title: value.title().parse().context(EmptyTitleSnafu {
            url: value.url().clone(),
        })?,
        notes: match value.notes().map(|x| x.parse::<NonEmptyString>()) {
            Some(Ok(text)) => Some(text),
            _ => None,
        },
        tags: value
            .tags()
            .map(|tagname| tagname.to_string())
            .join(",")
            .pipe(|tags| if tags.is_empty() { None } else { Some(tags) }),
        dt: Some(value.posted()),
        replace: Some(true),
        shared: Some(value.public()),
        to_read: Some(value.unread()),
    })
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                    public types & functions                                    //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Import a del.icio.us `/posts/all` response in JSON format
///
/// If you previously exported a bundle of posts from an indielinks instance via the `/posts/all`
/// endpoint, in JSON format, use this method to load them into another instance.
///
/// Regrettably, due to the format of the JSON document, the entire file will be loaded into memory,
/// making this implementation unsuitable for large imports. On the other hand, `/posts/all` is
/// unsuitable for large exports. I plan on providing new means of import & export that are more
/// suited to large amounts of data.
pub async fn import_posts_all<C, P>(
    client: C,
    api_net_location: &Origin,
    api_key: &SecretString,
    input_file: P,
    skip: Option<usize>,
    take: Option<usize>,
) -> Result<usize>
where
    // It would be nice to have an alias for this, but the trait_alias feature is only on nightly
    C: Service<
            http::Request<RequestBody>,
            Response = http::Response<bytes::Bytes>,
            Error = indielinks_shared::service::Error,
        > + Clone,
    P: AsRef<Path>,
{
    iter(
        // Shamefully read the entire file into memory & deserialize to a `PostsAllRsp`:
        File::open(input_file.as_ref())
            .context(FileSnafu {
                input_file: input_file.as_ref().to_path_buf(),
            })?
            .pipe(|f| from_reader::<File, PostsAllRsp>(f).context(DeserializeSnafu))?
            .posts
            // Convert the `.posts` member to an iterator over the indicated range:
            .into_iter()
            .skip(skip.unwrap_or(0))
            .take(take.unwrap_or(usize::MAX))
            // And convert each `Post` to a `PostAddReq`
            .map(try_from_post)
            .collect::<Result<Vec<_>>>()?
            .into_iter(),
    )
    .then(|post_add_request| {
        let client = client.clone();
        async move {
            import_post(client, api_net_location, api_key, post_add_request)
                .await
                // Would be nice to add context, here, but I don't want to pay the cost of a clone, or
                // even taking a clone of some piece of the `PostAddReq`, until I know I need it.
                .context(ImportSnafu)
        }
    })
    .collect::<Vec<Result<_>>>()
    .await
    .into_iter()
    .collect::<Result<Vec<_>>>()
    .map(|successes| successes.len())
}
