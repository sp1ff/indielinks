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

use atom_syndication::{Category, Entry, Link, Text, TextType};
use chrono::{DateTime, NaiveDate, Utc};
use email_address::EmailAddress;
use lazy_static::lazy_static;
use picky::key::{PrivateKey, PublicKey};
use regex::Regex;
#[cfg(feature = "backend")]
use scylla::{
    DeserializeRow,
    cluster::metadata::ColumnType,
    deserialize::{FrameSlice, value::DeserializeValue},
    errors::{DeserializationError, SerializationError, TypeCheckError},
    serialize::{
        value::SerializeValue,
        writers::{CellWriter, WrittenCellProof},
    },
};
use serde::{Deserialize, Deserializer, Serialize};
use snafu::{Backtrace, OptionExt, ResultExt, Snafu};
#[cfg(feature = "backend")]
use tap::Pipe;
use unicode_segmentation::UnicodeSegmentation;
use url::Url;
use uuid::Uuid;

use std::{collections::HashSet, fmt::Display, ops::Deref, str::FromStr};

use crate::nonempty_string::NonEmptyString;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       module Error type                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Snafu)]
// The `native_type_check!` macro, defined below, uses the Snafu "context selector" for the
// `ColumnTypeMismatch` variant below. In order to be able to invoke that macro in other crates, I
// need to make the context selectors public:
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("{email} is not a valid e-mail address"))]
    BadEmail { email: String, backtrace: Backtrace },
    #[snafu(display("{name} is not a valid indielinks username"))]
    BadUsername { name: String },
    #[cfg(feature = "backend")]
    #[snafu(display("{col_name} expected type {expected:?}; got {actual:?}"))]
    ColumnTypeMismatch {
        col_name: String,
        actual: Box<ColumnType<'static>>,
        expected: Box<ColumnType<'static>>,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to import an RSA key from PKCS8 format: {source}"))]
    FromPkcs8 {
        source: picky::key::KeyError,
        backtrace: Backtrace,
    },
    #[cfg(feature = "backend")]
    #[snafu(display("Can't deserialize a {typ} from a null frame slice"))]
    NoFrameSlice { typ: String, backtrace: Backtrace },
    #[snafu(display("Failed to obtain public key in PEM format; {source}"))]
    Pem {
        source: picky::key::KeyError,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to export an RSA private key to PKCS8 DER format; {source}"))]
    Pkcs8Der {
        source: pkcs8::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to export an RSA public key to DER format: {source}"))]
    PublicKeyDer {
        source: pkcs8::spki::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("{text} is not a valid `day` for a post"))]
    PostDay { text: String, backtrace: Backtrace },
    #[snafu(display("Failed to generate an RSA private key: {source}"))]
    RsaPrivateKeyGen {
        source: rsa::errors::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("{text} is not a valid SSM parameter name"))]
    SsmParameter { text: String, backtrace: Backtrace },
    #[snafu(display("{text} is not a valid tag name"))]
    Tagname { text: String, backtrace: Backtrace },
    #[snafu(display("Failed to parse {text} as an URL: {source}"))]
    Url {
        text: String,
        source: url::ParseError,
        backtrace: Backtrace,
    },
}

type Result<T> = std::result::Result<T, Error>;
type StdResult<T, E> = std::result::Result<T, E>;

// We start with a series of newtype structs to both refine native types & to allow me to work
// around Rust's orphaned trait rules and implement traits not defined by this crate
// (`DeserializeValue`, `SerializeValue`) on types not defined in this crate (`PublicKey`,
// `PrivateKey` and so on). It's all boilerplate; nothing terribly complex, but it *is* tedious. I
// wonder if I'm missing some handy crate that provides macros for this...

// This is kind of lame, but I'm in the process of updating the code to version 1.0 of the Scylla
// crate, and I don't want to get sidetracked handling the new ColumnType altogether.
#[cfg(feature = "backend")]
#[macro_export]
macro_rules! native_type_check {
    ($var_name:ident, $native_type:ident, $err_type:ty, $column_name:expr) => {
        ($var_name
            == &scylla::cluster::metadata::ColumnType::Native(
                scylla::cluster::metadata::NativeType::$native_type,
            ))
            .then_some(())
            .ok_or(<$err_type>::new(
                $crate::entities::ColumnTypeMismatchSnafu {
                    col_name: $column_name.to_owned(),
                    actual: Box::new($var_name.clone().into_owned()),
                    expected: Box::new(scylla::cluster::metadata::ColumnType::Native(
                        scylla::cluster::metadata::NativeType::$native_type,
                    )),
                }
                .build(),
            ))
    };
}

#[cfg(feature = "backend")]
pub fn mk_de_err(err: impl std::error::Error + Send + Sync + 'static) -> DeserializationError {
    DeserializationError::new(err)
}

#[cfg(feature = "backend")]
pub fn mk_ser_err(err: impl std::error::Error + Send + Sync + 'static) -> SerializationError {
    SerializationError::new(err)
}

pub fn mk_serde_de_err<'de, D: serde::Deserializer<'de>>(err: impl std::error::Error) -> D::Error {
    <D::Error as serde::de::Error>::custom(format!("{err:?}"))
}

/*pub*/
fn mk_serde_ser_err<S: serde::Serializer>(err: impl std::error::Error) -> S::Error {
    <S::Error as serde::ser::Error>::custom(format!("{err:?}"))
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                          Identifiers                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "backend")]
#[macro_export]
macro_rules! __define_id {
    ($type_name:ident) => {
        // Arggghhhh... the derive macro doesn't work with newtype structs.
        impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for $type_name {
            fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
                Uuid::type_check(typ)
            }
            fn deserialize(
                typ: &'metadata ColumnType<'metadata>,
                v: Option<FrameSlice<'frame>>,
            ) -> StdResult<Self, DeserializationError> {
                Ok(Self(<Uuid as DeserializeValue>::deserialize(typ, v)?))
            }
        }
        // Again, the derive macro doesn't work with newtype structs.
        impl SerializeValue for $type_name {
            fn serialize<'b>(
                &self,
                typ: &ColumnType<'_>,
                writer: CellWriter<'b>,
            ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
                SerializeValue::serialize(&self.0, typ, writer)
            }
        }
        // I plan to revisit this; while we would of course allow callers to get a UUID from an
        // "Id", it seems unsound to allow them to go in the other direction. The use case is tables
        // such as `likes_replies_shares` where entities of different sorts are stored together,
        // with their identifiers stored as a simple Uuid (along with a separate "sort" field). When
        // deserializing, we examine the "sort" and conver the UUID to the proper "Id" type.
        impl From<&Uuid> for $type_name {
            fn from(value: &Uuid) -> $type_name {
                $type_name(value.clone())
            }
        }
    };
}

#[cfg(not(feature = "backend"))]
#[macro_export]
macro_rules! __define_id {
    ($type_name:ident) => {};
}

/// # Introduction
///
/// Use this to declare a type intended to be used as an opaque identifier for some other sort of entity.
///
/// # Background
///
/// In a NoSQL world, we can't count on an auto-increment column in our tables to serve as an
/// opaque identifier. It is instead up to the application developer to assign their own ids.
/// Depending on the degree of integration with the database, I've seen implementations that assign
/// ranges of numeric identifiers to distinct nodes in the database (so as to avoid collisions), but
/// by far the most common approach is simply to move to a UUID (I guess this trades space for ease
/// of implementation).
///
/// I suppose I could have just used [Uuid] to represent this (wrapped in a newtype struct to
/// impement the ScyllaDB-related interfaces on it)... but I just couldn't bring myself to use the
/// same type to represent identifiers for users, tags and posts all at the same time.
///
/// This macro will define a newtype struct wrapping [Uuid] implementing the traits [Display],
/// [DeserializeValue] and [SerializeValue]. I thought to use a type alias, but those don't
/// work very well with newtype structs (in particular, you can't access the type's constructor
/// through the alias (not sure why)).
///
/// As an aside, [Display] will format the uuid in the form of an URN with namespace identifier
/// given by the corresponding macro argument.
#[macro_export]
macro_rules! define_id {
    ($type_name:ident, $nid:expr) => {
        #[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
        #[serde(transparent)]
        pub struct $type_name(Uuid);
        impl $type_name {
            pub fn new(s: &str) -> StdResult<$type_name, uuid::Error> {
                Ok($type_name(Uuid::parse_str(s)?))
            }
            pub fn from_uuid(uuid: Uuid) -> $type_name {
                $type_name(uuid)
            }
            // This seems like a landmine; I should probably just store strings in the same way I
            // display them?
            pub fn to_raw_string(&self) -> String {
                format!("{}", self.0.as_simple())
            }
        }
        impl Default for $type_name {
            fn default() -> Self {
                $type_name(Uuid::new_v4())
            }
        }
        impl Display for $type_name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                // I'm not thrilled with this-- I'd prefer to represent it as an URN for display
                // purposes. Thing is, this is the format used by `serde-dynamo`, so I want to be
                // consistent with that.
                write!(f, "{}", self.0.as_hyphenated())
            }
        }
        impl AsRef<Uuid> for $type_name {
            fn as_ref(&self) -> &Uuid {
                &self.0
            }
        }
        impl From<$type_name> for Uuid {
            fn from(value: $type_name) -> Self {
                value.0
            }
        }
        impl From<&$type_name> for $type_name {
            fn from(value: &$type_name) -> Self {
                $type_name(value.0)
            }
        }
        $crate::__define_id!($type_name);
    };
}

define_id!(UserId, "userid");
define_id!(PostId, "postid");

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                            Username                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

// indielinks usernames must be ASCII, may be from five to sixty-four chacacters in length, and
// must match the regex "^[a-zA-Z][-_.a-zA-Z0-9]+$".
const MIN_USERNAME_LENGTH: usize = 5;
const MAX_USERNAME_LENGTH: usize = 64;

lazy_static! {
    static ref USERNAME: Regex = Regex::new("^[a-zA-Z][-_.a-zA-Z0-9]+$").unwrap(/* known good */);
    static ref BANNED_USERNAMES: HashSet<&'static str> = HashSet::from(["login", "signup", "mint-key"]);
}

fn check_username(s: &str) -> bool {
    s.is_ascii()
        && s.len() >= MIN_USERNAME_LENGTH
        && s.len() <= MAX_USERNAME_LENGTH
        && USERNAME.is_match(s)
        && (!BANNED_USERNAMES.contains(s))
}

/// A refined type representing an indielinks username
// Boy... writing refined types in Rust involves a *lot* of boilerplate. I have to wonder if there
// isn't a better way...
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct Username(String);

impl Username {
    /// Construct a [Username] from a `&str`
    ///
    /// indielinks usernames must be ASCII, may be from six to sixty-four chacacters in length, and
    /// must match the regex "^\[a-zA-Z\]\[-_.a-zA-Z0-9\]+$". Use this constructor to create a [Username] instance
    /// by copying from a reference to [str]. To *move* a [String] into a [Username] (with validity checking)
    /// use [TryFrom::try_from()]
    pub fn new(name: &str) -> Result<Username> {
        check_username(name)
            .then_some(Username(name.to_owned()))
            .ok_or(
                BadUsernameSnafu {
                    name: name.to_owned(),
                }
                .build(),
            )
    }
    pub fn from_static(name: &'static str) -> Username {
        if check_username(name) {
            Username(name.to_owned())
        } else {
            panic!("{name} is not a valid Username")
        }
    }
}

impl AsRef<str> for Username {
    fn as_ref(&self) -> &str {
        self.0.as_ref()
    }
}

impl From<Username> for String {
    fn from(value: Username) -> Self {
        value.0
    }
}

impl From<&Username> for Username {
    fn from(value: &Username) -> Self {
        value.clone()
    }
}

impl From<&Username> for String {
    fn from(value: &Username) -> Self {
        value.0.clone()
    }
}

// Implement `Deserialize` by hand to fail if the serialized value isn't a legit `Username`
impl<'de> Deserialize<'de> for Username {
    fn deserialize<D>(deserializer: D) -> StdResult<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = <String as serde::Deserialize>::deserialize(deserializer)?;
        Username::try_from(s).map_err(mk_serde_de_err::<'de, D>)
    }
}

#[cfg(feature = "backend")]
impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for Username {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        String::type_check(typ)
    }
    fn deserialize(
        typ: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        Username::try_from(<String as DeserializeValue>::deserialize(typ, v)?).map_err(mk_de_err)
    }
}

impl Display for Username {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for Username {
    type Err = Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Username::new(s)
    }
}

#[cfg(feature = "backend")]
impl SerializeValue for Username {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        SerializeValue::serialize(&self.0, typ, writer)
    }
}

impl TryFrom<String> for Username {
    type Error = Error;

    fn try_from(name: String) -> std::result::Result<Self, Self::Error> {
        if check_username(&name) {
            Ok(Username(name))
        } else {
            BadUsernameSnafu { name }.fail()
        }
    }
}

// This requires taking a dependency on the `opentelemetry` crate, but is super-handy at the API
// implementation layer.
impl From<Username> for opentelemetry::Value {
    fn from(value: Username) -> Self {
        use opentelemetry::{StringValue, Value};
        let s: String = value.into();
        Value::String(StringValue::from(s))
    }
}

impl From<&Username> for opentelemetry::Value {
    fn from(value: &Username) -> Self {
        use opentelemetry::{StringValue, Value};
        let s: String = value.into();
        Value::String(StringValue::from(s))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           UserEmail                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// A refiend type representing an e-mail address
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct UserEmail(String);

impl UserEmail {
    pub fn new(email: &str) -> Result<UserEmail> {
        EmailAddress::is_valid(email)
            .then_some(UserEmail(email.to_string()))
            .context(BadEmailSnafu {
                email: email.to_string(),
            })
    }
}

impl AsRef<str> for UserEmail {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<UserEmail> for String {
    fn from(value: UserEmail) -> Self {
        value.0
    }
}
// Implement `Deserialize` by hand to fail if the serialized value isn't a legit `Username`
impl<'de> Deserialize<'de> for UserEmail {
    fn deserialize<D>(deserializer: D) -> StdResult<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = <String as serde::Deserialize>::deserialize(deserializer)?;
        UserEmail::try_from(s).map_err(mk_serde_de_err::<'de, D>)
    }
}

#[cfg(feature = "backend")]
impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for UserEmail {
    fn type_check(typ: &ColumnType) -> std::result::Result<(), TypeCheckError> {
        String::type_check(typ)
    }

    fn deserialize(
        typ: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> std::result::Result<Self, DeserializationError> {
        UserEmail::try_from(<String as DeserializeValue>::deserialize(typ, v)?).map_err(mk_de_err)
    }
}

impl Display for UserEmail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for UserEmail {
    type Err = Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        UserEmail::new(s)
    }
}

#[cfg(feature = "backend")]
impl SerializeValue for UserEmail {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> std::result::Result<WrittenCellProof<'b>, SerializationError> {
        SerializeValue::serialize(&self.0, typ, writer)
    }
}

impl TryFrom<String> for UserEmail {
    type Error = Error;

    fn try_from(email: String) -> std::result::Result<Self, Self::Error> {
        if EmailAddress::is_valid(&email) {
            Ok(UserEmail(email))
        } else {
            BadEmailSnafu { email }.fail()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                          SsmParameter                                          //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// A refined type representing an AWS Systems Manager Parameter Store parameter name
///
/// The daemon's secrets (peppers & signing keys) may be referenced in configuration by the name of
/// the SSM parameter from which they are to be fetched, rather than being written-down on disk.
/// This type refines [String] to legal hierarchical parameter names.
// <https://docs.aws.amazon.com/cli/latest/reference/ssm/put-parameter.html>:
//
// - Allowed characters: letters, numbers, and _ . - only (a-zA-Z0-9_.-). The / character is
// reserved separately, for hierarchy delineation.
// - Case-sensitive, and must be unique within a region.
// - No spaces — leading/trailing spaces get silently stripped by the service.
// - Can't be prefixed with aws or ssm (case-insensitive) — those prefixes are reserved for
// Amazon/service-created parameters.
// - Hierarchies use a leading /, e.g. /Dev/Production/East/Project-ABC/MyParameter. Max hierarchy
// depth is 15 levels.
// - Length: standard tier allows up to 1011 characters per fully-qualified name (2048 for
// advanced-tier parameters).
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct SsmParameter(String);

impl SsmParameter {
    pub fn new(name: String) -> Result<Self> {
        if [
            |n: &str| {
                !n.bytes().all(|x| {
                    x.is_ascii_alphanumeric() || x == b'_' || x == b'-' || x == b'.' || x == b'/'
                })
            },
            |n: &str| n.contains(" "),
            |n: &str| n.starts_with("aws") || n.starts_with("ssm"),
            |n: &str| n.chars().filter(|x| *x == '/').count() > 15,
            |n: &str| n.is_empty() || n.len() > 1011,
            |n: &str| n.contains("/") && !n.starts_with("/"),
            |n: &str| n == "/",
        ]
        .iter()
        .any(|check| check(&name))
        {
            SsmParameterSnafu { text: name }.fail()
        } else {
            Ok(Self(name))
        }
    }
    // panics on invalid
    pub fn from_static(name: &'static str) -> Self {
        Self::new(name.to_owned()).expect("{name} is not a valid parameter name")
    }
}

impl<'de> Deserialize<'de> for SsmParameter {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
        <String as serde::Deserialize>::deserialize(deserializer)?
            .parse::<SsmParameter>()
            .map_err(mk_serde_de_err::<'de, D>)
    }
}

impl TryFrom<String> for SsmParameter {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        SsmParameter::new(value)
    }
}

impl TryFrom<&str> for SsmParameter {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self> {
        SsmParameter::new(value.to_owned())
    }
}

impl FromStr for SsmParameter {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        SsmParameter::new(s.to_owned())
    }
}

impl From<SsmParameter> for String {
    fn from(b: SsmParameter) -> String {
        b.0
    }
}

impl From<&SsmParameter> for String {
    fn from(value: &SsmParameter) -> Self {
        value.0.clone()
    }
}

impl AsRef<str> for SsmParameter {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for SsmParameter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Newtype to work around Rust's orphaned traits rule
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct StorUrl(Url);

// Implement `Deserialize` by hand to fail if the serialized value isn't a legit URL
impl<'de> Deserialize<'de> for StorUrl {
    fn deserialize<D>(deserializer: D) -> StdResult<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = <String as serde::Deserialize>::deserialize(deserializer)?;
        StorUrl::try_from(s).map_err(mk_serde_de_err::<'de, D>)
    }
}

#[cfg(feature = "backend")]
impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for StorUrl {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        String::type_check(typ)
    }
    fn deserialize(
        typ: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        StorUrl::try_from(<String as DeserializeValue>::deserialize(typ, v)?).map_err(mk_de_err)
    }
}

#[cfg(feature = "backend")]
impl SerializeValue for StorUrl {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        SerializeValue::serialize(&self.0.as_str(), typ, writer)
    }
}

impl Deref for StorUrl {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

impl AsRef<str> for StorUrl {
    fn as_ref(&self) -> &str {
        self.deref()
    }
}

impl AsRef<Url> for StorUrl {
    fn as_ref(&self) -> &Url {
        &self.0
    }
}

impl From<StorUrl> for String {
    fn from(value: StorUrl) -> Self {
        value.0.to_string()
    }
}

impl From<StorUrl> for Url {
    fn from(value: StorUrl) -> Self {
        value.0
    }
}

impl From<&StorUrl> for Url {
    fn from(value: &StorUrl) -> Self {
        value.0.clone()
    }
}

impl From<Url> for StorUrl {
    fn from(value: Url) -> Self {
        Self(value)
    }
}

impl From<&Url> for StorUrl {
    fn from(value: &Url) -> Self {
        Self(value.clone())
    }
}

impl TryFrom<String> for StorUrl {
    type Error = Error;

    fn try_from(s: String) -> std::result::Result<Self, Self::Error> {
        Ok(StorUrl(Url::parse(&s).context(UrlSnafu { text: s })?))
    }
}

impl Display for StorUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                            TagName                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

const MAX_TAGNAME_LENGTH: usize = 255;

fn check_tagname(s: &str) -> bool {
    [
        !s.is_empty(),
        UnicodeSegmentation::graphemes(s, true).count() <= MAX_TAGNAME_LENGTH,
        !s.contains(char::is_whitespace),
        !s.contains(','),
    ]
    .into_iter()
    // Ack! Does Rust really not offer the identity operator?
    .all(|x| x)
}

/// Following Pinboard conventions, tags may be up to 255 characters in length; the Pinboard [docs]
/// say "All entities are encoded as UTF-8. In the length limits below, 'characters' means logical
/// characters rather than bytes." I'm not sure what is meant by "logical characters", but I'm going
/// to use Unicode graphemes. Tags may not include whitespace. AFAICT, del.icio.us tags could
/// contain commas, but Pinboard disallows them, so I will, too.
///
/// [docs]: https://pinboard.in/api/
///
/// Pinboard also provides a feature of "private tags": if the tag begins with an ASCII period, it
/// is considered private. I model that here, although I haven't decided how to deal with it more
/// generally.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct Tagname(String);

impl Tagname {
    /// Correct-by-construction [Tagname] constructor
    pub fn new(text: &str) -> Result<Tagname> {
        check_tagname(text)
            .then_some(Tagname(text.to_string()))
            .ok_or(
                TagnameSnafu {
                    text: text.to_string(),
                }
                .build(),
            )
    }
    pub fn private(&self) -> bool {
        self.0.as_bytes()[0] == b'.' // Index is safe
    }
}

impl AsRef<str> for Tagname {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<Tagname> for String {
    fn from(value: Tagname) -> Self {
        value.0
    }
}

// Implement `Deserialize` by hand to fail if the serialized value isn't a legit `Tagname`
impl<'de> Deserialize<'de> for Tagname {
    fn deserialize<D>(deserializer: D) -> StdResult<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = <String as serde::Deserialize>::deserialize(deserializer)?;
        Tagname::try_from(s).map_err(mk_serde_de_err::<'de, D>)
    }
}

#[cfg(feature = "backend")]
impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for Tagname {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        String::type_check(typ)
    }
    fn deserialize(
        typ: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        Tagname::try_from(<String as DeserializeValue>::deserialize(typ, v)?).map_err(mk_de_err)
    }
}

impl std::fmt::Display for Tagname {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for Tagname {
    type Err = Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Tagname::new(s)
    }
}

#[cfg(feature = "backend")]
impl SerializeValue for Tagname {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        SerializeValue::serialize(&self.0, typ, writer)
    }
}

impl TryFrom<&str> for Tagname {
    type Error = Error;

    fn try_from(name: &str) -> std::result::Result<Self, Self::Error> {
        if check_tagname(name) {
            Ok(Tagname(name.to_owned()))
        } else {
            TagnameSnafu {
                text: name.to_owned(),
            }
            .fail()
        }
    }
}

impl TryFrom<String> for Tagname {
    type Error = Error;

    fn try_from(name: String) -> std::result::Result<Self, Self::Error> {
        if check_tagname(&name) {
            Ok(Tagname(name))
        } else {
            TagnameSnafu { text: name }.fail()
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn ssm_parameter() {
        assert!(SsmParameter::new("/indielinks/prod/peppers".to_owned()).is_ok());
        assert!(SsmParameter::new("/indielinks/prod/signing-keys".to_owned()).is_ok());
        assert!(SsmParameter::new("/a".to_owned()).is_ok());
        // Empty, missing the leading slash, bare slash, and out-of-charset characters are all
        // rejected
        assert!(SsmParameter::new("".to_owned()).is_err());
        assert!(SsmParameter::new("indielinks/prod/peppers".to_owned()).is_err());
        assert!(SsmParameter::new("/".to_owned()).is_err());
        assert!(SsmParameter::new("/indielinks prod peppers".to_owned()).is_err());
        assert!(SsmParameter::new("/indielinks%2Fprod".to_owned()).is_err());
        // Deserialization applies the same validation
        assert!(serde_json::from_str::<SsmParameter>("\"/indielinks/prod/peppers\"").is_ok());
        assert!(serde_json::from_str::<SsmParameter>("\"indielinks/prod/peppers\"").is_err());
    }

    #[test]
    fn tagname() {
        assert!(Tagname::new("").is_err());
        assert!(Tagname::new("我翻开日记，第一行便写着：“今天晚饭以后，我就无缘无故地觉得有些怕人。”我不知道怕在哪里，可是既然怕人，便躲到屋里，不敢见谁。我越想越觉得奇怪，这里的人，同住了这么多年，他们的脸色本来并不怎样可怕，但近来却时时都换了模样似的，连那小孩子也诡秘地望着我。我想，我自己总没有得罪他们罢？因为从前是不怕的。可是一想到他们那样的眼色，心里就慌起来，似乎随时都要露出牙齿，向我扑来 我便心跳得更厉害，走到门口，看看天色还早，却又不敢出门，生怕有人看见我。于是，只好坐下来，怀疑四壁的缝隙里也藏着窥伺的眼睛。我拿起一本书想看看，却又不知翻到哪里好，觉得每一页上，都仿佛写着“吃人”两个字，阴森森地直扑到我眼前，让我毛骨悚然。").is_err());
        assert!(Tagname::new("foo bar").is_err());
        assert!(Tagname::new("foo,bar").is_err());
        assert!(Tagname::new("aws").is_ok());
        assert!(Tagname::new("我不知道怕在哪里").is_ok());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                            PostDay                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

// It might be worth giving the `refined` crate a look: <https://github.com/tomoikey/refined_type>.
// My concern is that in order to implement things like `SerializeValue` & `DeserializeValue`, I'll
// have to wrap the refined type in a newtype. That might be fine, but for now I'd prefer to do that
// in a separate patch.

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct PostDay(String);

lazy_static! {
    static ref POST_DAY: Regex = Regex::new("^[0-9]{4}-[0-9]{2}-[0-9]{2}$").unwrap(/* known good */);
}

fn check_postday(s: &str) -> bool {
    POST_DAY.is_match(s)
}

impl PostDay {
    pub fn new(s: &str) -> Result<PostDay> {
        if check_postday(s) {
            Ok(PostDay(s.to_string()))
        } else {
            Err(PostDaySnafu {
                text: s.to_string(),
            }
            .build())
        }
    }
}

impl AsRef<str> for PostDay {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<PostDay> for String {
    fn from(value: PostDay) -> Self {
        value.0
    }
}

// Implement `Deserialize` by hand to fail if the serialized value isn't a legit `PostDay`
impl<'de> Deserialize<'de> for PostDay {
    fn deserialize<D>(deserializer: D) -> StdResult<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = <String as serde::Deserialize>::deserialize(deserializer)?;
        PostDay::try_from(s).map_err(mk_serde_de_err::<'de, D>)
    }
}

#[cfg(feature = "backend")]
impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for PostDay {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        native_type_check!(typ, Ascii, TypeCheckError, "PostDay")
    }
    fn deserialize(
        _: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        v.ok_or(
            NoFrameSliceSnafu {
                typ: "PostDay".to_owned(),
            }
            .build(),
        )
        .map_err(mk_de_err)?
        .as_slice()
        .pipe(std::str::from_utf8)
        .map_err(mk_de_err)?
        .pipe(PostDay::new)
        .map_err(mk_de_err)?
        .pipe(Ok)
    }
}

impl std::fmt::Display for PostDay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::convert::From<DateTime<Utc>> for PostDay {
    fn from(value: DateTime<Utc>) -> Self {
        PostDay(value.format("%Y-%m-%d").to_string())
    }
}

impl std::convert::From<&DateTime<Utc>> for PostDay {
    fn from(value: &DateTime<Utc>) -> Self {
        PostDay(value.format("%Y-%m-%d").to_string())
    }
}

impl std::convert::From<NaiveDate> for PostDay {
    fn from(value: NaiveDate) -> Self {
        PostDay(value.format("%Y-%m-%d").to_string())
    }
}

impl std::convert::From<&NaiveDate> for PostDay {
    fn from(value: &NaiveDate) -> Self {
        PostDay(value.format("%Y-%m-%d").to_string())
    }
}

#[cfg(feature = "backend")]
impl SerializeValue for PostDay {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        native_type_check!(typ, Ascii, SerializationError, "PostDay")?;
        self.0
            .to_string()
            .as_bytes()
            .pipe(|x| writer.set_value(x))
            .map_err(mk_ser_err)?
            .pipe(Ok)
    }
}

impl TryFrom<String> for PostDay {
    type Error = Error;

    fn try_from(text: String) -> std::result::Result<Self, Self::Error> {
        if check_postday(&text) {
            Ok(PostDay(text))
        } else {
            PostDaySnafu { text }.fail()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                              Post                                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Represents an indielinks post
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "backend", derive(DeserializeRow))]
pub struct Post {
    url: StorUrl,
    user_id: UserId,
    id: PostId,
    posted: DateTime<Utc>,
    day: PostDay,
    title: String,
    notes: Option<NonEmptyString>,
    tags: HashSet<Tagname>,
    public: bool,
    unread: bool,
}

impl Post {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        url: &StorUrl,
        id: &PostId,
        user_id: &UserId,
        posted: &DateTime<Utc>,
        title: &str,
        notes: Option<&NonEmptyString>,
        tags: &HashSet<Tagname>,
        public: bool,
        unread: bool,
    ) -> Post {
        Post {
            url: url.clone(),
            user_id: *user_id,
            id: *id,
            posted: *posted,
            day: posted.into(),
            title: title.to_string(),
            notes: notes.cloned(),
            tags: tags.clone(),
            public,
            unread,
        }
    }
    pub fn day(&self) -> PostDay {
        self.day.clone()
    }
    pub fn delete_tag(&mut self, tag: &Tagname) {
        self.tags.remove(tag);
    }
    pub fn id(&self) -> PostId {
        self.id
    }
    pub fn notes(&self) -> Option<&str> {
        self.notes.as_deref()
    }
    pub fn posted(&self) -> DateTime<Utc> {
        self.posted
    }
    pub fn public(&self) -> bool {
        self.public
    }
    pub fn rename_tag(&mut self, from: &Tagname, to: &Tagname) {
        if self.tags.remove(from) {
            self.tags.insert(to.clone());
        }
    }
    pub fn tags(&self) -> impl Iterator<Item = &Tagname> {
        self.tags.iter()
    }
    pub fn title(&self) -> &str {
        &self.title
    }
    pub fn unread(&self) -> bool {
        self.unread
    }
    pub fn url(&self) -> &StorUrl {
        &self.url
    }
    pub fn user_id(&self) -> UserId {
        self.user_id
    }
}

impl From<Post> for Entry {
    fn from(post: Post) -> Self {
        Entry {
            title: Text {
                value: post.title,
                base: None,
                lang: None,
                r#type: TextType::Text,
            },
            id: post.url.clone().into(),
            updated: post.posted.into(),
            categories: post
                .tags
                .into_iter()
                .map(|tagname| Category {
                    term: tagname.to_string(),
                    scheme: None,
                    label: None,
                })
                .collect(),
            links: vec![Link {
                href: post.url.into(),
                ..Default::default()
            }],
            summary: post.notes.map(|s| Text {
                value: s.into(),
                base: None,
                lang: None,
                r#type: TextType::Text,
            }),
            ..Default::default()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         UserPublicKey                                          //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Newtype idiom to work around Rust's orphaned trait rule
// `UserPublicKey` isn't a refined type; it's just a wrapper on which to hang trait implementations
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(transparent)]
pub struct UserPublicKey(#[serde(with = "serde_publickey")] PublicKey);

impl UserPublicKey {
    pub fn to_pem(&self) -> Result<String> {
        self.0.to_pem_str().context(PemSnafu)
    }
}

#[cfg(feature = "backend")]
impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for UserPublicKey {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        native_type_check!(typ, Ascii, TypeCheckError, "PublicKey")
    }
    fn deserialize(
        _: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        v.ok_or(
            NoFrameSliceSnafu {
                typ: "PublicKey".to_owned(),
            }
            .build(),
        )
        .map_err(mk_de_err)?
        .as_slice()
        .pipe(std::str::from_utf8)
        .map_err(mk_de_err)?
        .pipe(PublicKey::from_pem_str)
        .map_err(mk_de_err)?
        .pipe(UserPublicKey)
        .pipe(Ok)
    }
}

#[cfg(feature = "backend")]
impl SerializeValue for UserPublicKey {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        native_type_check!(typ, Ascii, SerializationError, "PublicKey")?;
        self.0
            .to_pem_str()
            .map_err(mk_ser_err)?
            .as_bytes()
            .pipe(|x| writer.set_value(x))
            .map_err(mk_ser_err)?
            .pipe(Ok)
    }
}

mod serde_publickey {
    use super::*;
    use serde::{Deserializer, Serializer};
    use tap::Pipe;

    pub fn serialize<S: Serializer>(pub_key: &PublicKey, ser: S) -> StdResult<S::Ok, S::Error> {
        pub_key
            .to_pem_str()
            .map_err(mk_serde_ser_err::<S>)?
            .pipe(|s| <String as serde::Serialize>::serialize(&s, ser))
    }

    pub fn deserialize<'de, D>(de: D) -> StdResult<PublicKey, D::Error>
    where
        D: Deserializer<'de>,
    {
        <String as serde::Deserialize>::deserialize(de)
            .map_err(mk_serde_de_err::<'de, D>)?
            .pipe_ref(|s| PublicKey::from_pem_str(s))
            .map_err(mk_serde_de_err::<'de, D>)?
            .pipe(Ok)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         UserPrivateKey                                          //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Newtype idiom to work around Rust's orphaned trait rule
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(transparent)]
// `UserPrivateKey` isn't a refined type; it's just a wrapper on which to hang trait implementations
pub struct UserPrivateKey(#[serde(with = "serde_privatekey")] PrivateKey);

impl UserPrivateKey {
    pub fn to_pem(&self) -> Result<String> {
        self.0.to_pem_str().context(PemSnafu)
    }
}

impl AsRef<PrivateKey> for UserPrivateKey {
    fn as_ref(&self) -> &PrivateKey {
        &self.0
    }
}

#[cfg(feature = "backend")]
impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for UserPrivateKey {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        native_type_check!(typ, Ascii, TypeCheckError, "PrivateKey")
    }
    fn deserialize(
        _: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        v.ok_or(
            NoFrameSliceSnafu {
                typ: "PrivateKey".to_owned(),
            }
            .build(),
        )
        .map_err(mk_de_err)?
        .as_slice()
        .pipe(std::str::from_utf8)
        .map_err(mk_de_err)?
        .pipe(PrivateKey::from_pem_str)
        .map_err(mk_de_err)?
        .pipe(UserPrivateKey)
        .pipe(Ok)
    }
}

#[cfg(feature = "backend")]
impl SerializeValue for UserPrivateKey {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        native_type_check!(typ, Ascii, SerializationError, "PrivateKey")?;
        self.0
            .to_pem_str()
            .map_err(mk_ser_err)?
            .as_bytes()
            .pipe(|x| writer.set_value(x))
            .map_err(mk_ser_err)?
            .pipe(Ok)
    }
}

mod serde_privatekey {
    use super::*;
    use serde::{Deserializer, Serializer};
    use tap::Pipe;

    pub fn serialize<S: Serializer>(pub_key: &PrivateKey, ser: S) -> StdResult<S::Ok, S::Error> {
        pub_key
            .to_pem_str()
            .map_err(mk_serde_ser_err::<S>)?
            .pipe(|s| <String as serde::Serialize>::serialize(&s, ser))
    }

    pub fn deserialize<'de, D>(de: D) -> StdResult<PrivateKey, D::Error>
    where
        D: Deserializer<'de>,
    {
        <String as serde::Deserialize>::deserialize(de)
            .map_err(mk_serde_de_err::<'de, D>)?
            .pipe_ref(|s| PrivateKey::from_pem_str(s))
            .map_err(mk_serde_de_err::<'de, D>)?
            .pipe(Ok)
    }
}

/// Generate a 2048-bit RSA keypair
pub fn generate_rsa_keypair() -> Result<(UserPublicKey, UserPrivateKey)> {
    use pkcs8::{EncodePrivateKey, EncodePublicKey};

    let mut rng = rand::rng();
    let rsa_priv_key = rsa::RsaPrivateKey::new(&mut rng, 2048).context(RsaPrivateKeyGenSnafu)?;
    let rsa_pub_key = rsa::RsaPublicKey::from(&rsa_priv_key);

    Ok((
        UserPublicKey(
            PublicKey::from_der(
                rsa_pub_key
                    .to_public_key_der()
                    .context(PublicKeyDerSnafu)?
                    .as_bytes(),
            )
            .context(FromPkcs8Snafu)?,
        ),
        UserPrivateKey(
            PrivateKey::from_pkcs8(
                rsa_priv_key
                    .to_pkcs8_der()
                    .context(Pkcs8DerSnafu)?
                    .as_bytes(),
            )
            .context(FromPkcs8Snafu)?,
        ),
    ))
}
