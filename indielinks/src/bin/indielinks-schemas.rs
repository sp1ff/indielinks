// Copyright (C) 2024-2026 Michael Herstine <sp1ff@pobox.com>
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

//! # indielinks-schemas
//!
//! indielinks-schemas is a tool for creating & updating the datastore schemas required by [indielinks].
//!
//! ## Introduction
//!
//! Like any web service, [indielinks] needs to write down state in a persistent manner. For
//! generations, the default choice in this situation was a Relational Database Management System
//! (or RDBMS, for short). Over the last twenty years or so, there's been a Cambrian explosion of
//! alternatives. These alternatives are frequently grouped under the rubric "NoSQL", and while at
//! their inception at the dawn of internet-scale companies they were something obscure and only
//! found in closed-source codebases like Google & Twitter, by 2024 they were widely used, and
//! common in open source code.
//!
//! [indielinks] is designed to work with any "BigTable-style" wide-column store. At the time of
//! this writing, it supports AWS' DynamoDB and ScyllaDB (over both the native & Alternator
//! interfaces). We are therefore still confronted with the problem of schema definition &
//! migration. [indielinks-schemas] is a tool, intended to be run at installation, for both creating
//! the initial [indielinks] schema in the user's chosen data store as well as updating the schema
//! as part of subsequent upgrades.
//!
//! It would have been more in keeping with my design goal of operational simplicity to build this
//! functionality into the [indielinks] binary itself, but that presented difficulties when running
//! [indielinks] in a cluster-- which node should be responsible for this function? I suppose we
//! could have waited for the Raft cluster to be initialized, and then have the leader do it, but
//! Raft cluster initialization depends on having the data store up & the schema created!
//!
//! ## DynamoDB
//!
//! I could have scripted this using the AWS CLI, but I didn't want to introduce that dependency. I
//! could have scripted this using the Python `boto3` library, but didn't want to introduce Python
//! code to the project (on the occasions that it actually works, Python inevitably becomes a
//! maintenance headache).
//!
//! ## ScylalDB
//!
//! I could have used the `cqlsh` tool to script this, but `cqlsh` is regrettably implemented in
//! Python, and even when one can successfully install Python packages, they invariably become a
//! maintenance headache. The convention in the ScyllaDB community seems to be to define schemas in
//! cqlsh, but parse them in your application code and use whatever ScyllaDB library you're using
//! already to execute it (see [here], e.g.)
//!
//! [here]: https://github.com/scylladb/care-pet/blob/master/rust/src/database/migrate/mod.rs

// Cf. <https://github.com/rust-lang/rust/issues/159228>
#![recursion_limit = "256"]

use std::{
    env::{self, VarError},
    fs, io,
    net::SocketAddr,
    ops::Deref,
    path::{Path, PathBuf},
    result::Result as StdResult,
    sync::Arc,
};

use clap::{crate_authors, crate_version, value_parser, Arg, ArgAction, Command};
use futures::{future::BoxFuture, stream::iter, StreamExt};
use indielinks_shared::{
    credentials::Credentials,
    known_good,
    scylla::{create_client as create_scylla_client, Translation},
};
use serde::Serialize;
use snafu::{prelude::*, Backtrace, Report};
use tap::Pipe;
use tempfile::NamedTempFile;
use tracing::{info, Level};
use tracing_subscriber::{
    fmt::{self},
    layer::SubscriberExt,
    EnvFilter, Layer, Registry,
};

use indielinks_shared::dynamodb::{
    create_client as create_dynamodb_client, Location as DynamoLocation,
};

use indielinks::{
    dynamodb::get_current_schema_version as get_current_dynamodb_schema_version,
    dynamodb_schemas::create_schema as create_dynamodb_schema,
    peppers::Peppers,
    scylla::{
        create_schema as create_scylladb_schema,
        get_current_schema_version as get_current_scylla_schema_version,
    },
    signing_keys::SigningKeys,
};

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                        crate error type                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Application error type
#[derive(Snafu)]
pub enum Error {
    #[snafu(display("failed to canonicalize {path:?}"))]
    Canonicalize {
        path: PathBuf,
        source: std::io::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("While creating the schema, {source}"))]
    CreateSchema { source: indielinks::scylla::Error },
    #[snafu(display("When creating the DDB client, {source}"))]
    DdbClient {
        source: indielinks_shared::dynamodb::Error,
    },
    #[snafu(display("While updating the DynamoDB schema, {source:#?}"))]
    DdbSchemaUpdate {
        #[snafu(source(from(indielinks::dynamodb_schemas::Error, Box::new)))]
        source: Box<indielinks::dynamodb_schemas::Error>,
        backtrace: Backtrace,
    },
    #[snafu(display("While fetching the current schema version, {source:#?}"))]
    DdbSchemaVersion { source: indielinks::dynamodb::Error },
    #[snafu(display("Failed to parse RUST_LOG: {source}"))]
    EnvFilter {
        source: tracing_subscriber::filter::FromEnvError,
    },
    #[snafu(display("failed to generate new peppers"))]
    NewPeppers { source: indielinks::peppers::Error },
    #[snafu(display("failed to generate new signing keys"))]
    NewSigningKeys {
        source: indielinks::signing_keys::Error,
    },
    #[snafu(display("No endpoint URLs specified"))]
    NoEndpoints { backtrace: Backtrace },
    #[snafu(display("No sub-command given; try --help"))]
    NoSubCommand,
    #[snafu(display("failed to find the parent directory of {path:?}"))]
    Parent { path: PathBuf, backtrace: Backtrace },
    #[snafu(display("failed to serialize the pepper to TOML"))]
    Pepper {
        source: toml::ser::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("failed to read the configuration file {path:?}"))]
    ReadConfig {
        path: PathBuf,
        source: std::io::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("failed to rename the temporary file to the new configuration file"))]
    Rename {
        source: std::io::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("When creating the Scylla client, {source}"))]
    ScyllaClient {
        source: indielinks_shared::scylla::Error,
    },
    #[snafu(display("While updating the schema, {source:#?}"))]
    ScyllaSchemaUpdate { source: indielinks::scylla::Error },
    #[snafu(display("While fetching the current schema version, {source:#?}"))]
    ScyllaSchemaVersion { source: indielinks::scylla::Error },
    #[snafu(display("failed to serialize the signing keys to TOML"))]
    SigningKeys {
        source: toml::ser::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to set the tracing subscriber: {source}"))]
    Subscriber {
        source: tracing::subscriber::SetGlobalDefaultError,
    },
    #[snafu(display("failed to create a temporary file next to {path:?}"))]
    TempFile {
        path: PathBuf,
        source: std::io::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("failed to write the temporary file"))]
    WriteTempFile {
        source: std::io::Error,
        backtrace: Backtrace,
    },
}

impl Error {
    pub fn backtrace(&self) -> Option<&Backtrace> {
        match self {
            Error::Canonicalize {
                path: _,
                source: _,
                backtrace,
            } => Some(backtrace),
            Error::DdbSchemaUpdate {
                source: _,
                backtrace,
            } => Some(backtrace),
            Error::NoEndpoints { backtrace } => Some(backtrace),
            Error::Parent { path: _, backtrace } => Some(backtrace),
            Error::Pepper {
                source: _,
                backtrace,
            } => Some(backtrace),
            Error::ReadConfig {
                path: _,
                source: _,
                backtrace,
            } => Some(backtrace),
            Error::Rename {
                source: _,
                backtrace,
            } => Some(backtrace),
            Error::SigningKeys {
                source: _,
                backtrace,
            } => Some(backtrace),
            Error::TempFile {
                path: _,
                source: _,
                backtrace,
            } => Some(backtrace),
            Error::WriteTempFile {
                source: _,
                backtrace,
            } => Some(backtrace),
            _ => None,
        }
    }
}

impl std::fmt::Debug for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", Report::from_error(self))?;
        match (env::var("RUST_BACKTRACE"), self.backtrace()) {
            (Ok(val), Some(backtrace)) if "1" == &val => {
                write!(f, "{}", backtrace)
            }
            (Ok(_), Some(_)) => {
                write!(f, "set RUST_BACKTRACE=1 to print a stack trace")
            }
            (Ok(_), None) => {
                write!(f, "(no backtrace available)")
            }
            (Err(VarError::NotPresent), _) => Ok(()),
            (Err(err), _) => {
                write!(f, "while looking-up RUST_BACKTRACE, {}", err)
            }
        }
    }
}

type Result<T> = std::result::Result<T, Error>;

////////////////////////////////////////////////////////////////////////////////////////////////////

fn configure_logging(debug: bool, verbose: bool, quiet: bool, plain: bool) -> Result<()> {
    let (level, level_others) = match (debug, verbose, quiet) {
        (true, _, _) => (Level::TRACE, Level::DEBUG),
        (false, true, _) => (Level::DEBUG, Level::INFO),
        (false, false, true) => (Level::ERROR, Level::ERROR),
        _ => (Level::INFO, Level::WARN),
    };
    let filter = EnvFilter::builder()
        .with_default_directive(level.into())
        .from_env()
        .context(EnvFilterSnafu)?
        // This is kinda lame, but having crates on which we depend log at the same level
        // as us can be very confusing. The user can always override this via
        // RUST_LOG, in any event.
        .add_directive(format!("aws_config={level_others}").parse().unwrap(/* known good */))
        .add_directive(format!("aws_runtime={level_others}").parse().unwrap(/* known good */))
        .add_directive(format!("aws_sdk_dynamodb={level_others}").parse().unwrap(/* known good */))
        .add_directive(format!("aws_sdk_sts={level_others}").parse().unwrap(/* known good */))
        .add_directive(format!("aws_sigv4={level_others}").parse().unwrap(/* known good */))
        .add_directive(
            format!("aws_smithy_http_client={level_others}").parse().unwrap(/* known good */),
        )
        .add_directive(
            format!("aws_smithy_runtime={level_others}").parse().unwrap(/* known good */),
        )
        .add_directive(
            format!("aws_smithy_runtime_api={level_others}").parse().unwrap(/* known good */),
        )
        .add_directive(format!("hyper={level_others}").parse().unwrap(/* known good */))
        .add_directive(format!("openraft={level_others}").parse().unwrap(/* known good */))
        .add_directive(format!("scylla={level_others}").parse().unwrap(/* known good */))
        .add_directive(format!("indielinks={level_others}").parse().unwrap(/* known good */));
    let formatter: Box<dyn Layer<Registry> + Send + Sync> = if plain {
        Box::new(
            fmt::Layer::default()
                .compact()
                .with_ansi(false)
                .with_writer(io::stdout),
        )
    } else {
        Box::new(fmt::Layer::default().json().with_writer(io::stdout))
    };
    tracing::subscriber::set_global_default(Registry::default().with(formatter).with(filter))
        .context(SubscriberSnafu)
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                   schema version management                                    //
////////////////////////////////////////////////////////////////////////////////////////////////////

const SCHEMA_VERSION: u32 = 0;

// Each function is expected to update `schema_migrations` on successful completion
// Can be implemented as:
//     fn test2(_: aws_sdk_dynamodb::Client) -> BoxFuture<'static, Result<()>> {
//         ...
//     }
pub type ScyllaDbSchemaUpdate =
    fn(Arc<scylla::client::session::Session>) -> BoxFuture<'static, Result<()>>;

const CQL_SCHEMAS: &[ScyllaDbSchemaUpdate] = &[
    |session| {
        Box::pin(async move {
            create_scylladb_schema(session, include_str!("../../schemas/0.cql"), 0)
                .await
                .context(CreateSchemaSnafu)
        })
    },
    // The next one will look like:
    // |session| {
    //     Box::pin(async move {
    //         create_scylladb_schema(session, include_str!("../../schemas/1.cql"), 1)
    //             .await
    //             .context(CreateSchemaSnafu)
    //     })
    // },
];

// Each function is expected to update `schema_versions` on successful completion
// Can be written as:
//     fn test2(_: aws_sdk_dynamodb::Client) -> BoxFuture<'static, Result<()>> {
//         ...
//     }
type DynamoDbSchemaUpdate = fn(aws_sdk_dynamodb::Client) -> BoxFuture<'static, Result<()>>;

const DDB_FNS: &[DynamoDbSchemaUpdate] = &[
    |client| {
        Box::pin(async move {
            create_dynamodb_schema(client)
                .await
                .context(DdbSchemaUpdateSnafu)
        })
    },
    // The next one will look like:
    // |client| {
    //     Box::pin(async move {
    //         ddb_schema_migration_ver_1(client)
    //             .await
    //             .context(DdbSchemaUpdateSnafu)
    //     })
    // },
];

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       Secrets Generation                                       //
////////////////////////////////////////////////////////////////////////////////////////////////////

// Throwaway struct to make the output structure mimic that of the configuration file
#[derive(Clone, Debug, Serialize)]
struct Pepper {
    pepper: Peppers,
}

// Ditto:
#[derive(Clone, Debug, Serialize)]
struct SigningKeysInner {
    #[serde(rename = "signing-keys")]
    signing_keys: SigningKeys,
}

#[derive(Clone, Debug, Serialize)]
struct SigningKeysOuter {
    #[serde(rename = "signing-keys")]
    signing_keys: SigningKeysInner,
}

fn generate_secrets<P: AsRef<Path>>(path: P) -> Result<()> {
    let peppers = toml::to_string(&Pepper {
        pepper: Peppers::from_entropy(),
    })
    .context(PepperSnafu)?;

    let signing_keys = toml::to_string(&SigningKeysOuter {
        signing_keys: SigningKeysInner {
            signing_keys: SigningKeys::from_entropy(),
        },
    })
    .context(SigningKeysSnafu)?;

    let tmpfile = NamedTempFile::new_in(
        path.as_ref()
            .canonicalize()
            .context(CanonicalizeSnafu {
                path: path.as_ref().to_path_buf(),
            })?
            .parent()
            .context(ParentSnafu {
                path: path.as_ref().to_path_buf(),
            })?,
    )
    .context(TempFileSnafu {
        path: path.as_ref().to_path_buf(),
    })?;

    fs::read_to_string(path.as_ref())
        .context(ReadConfigSnafu {
            path: path.as_ref().to_path_buf(),
        })?
        .replace("PEPPER\n", &peppers)
        .replace("SIGNINGKEYS\n", &signing_keys)
        .pipe(|text| fs::write(&tmpfile, &text))
        .context(WriteTempFileSnafu)?;

    fs::rename(tmpfile, path).context(RenameSnafu)
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                              main                                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::main]
async fn main() -> Result<()> {
    // Later: move these to be static asserts?
    assert!(CQL_SCHEMAS.len() == SCHEMA_VERSION as usize + 1, "There is a mismatch between the number of CQL schema files and the current schema version. This should have been a compilation error.");
    assert!(DDB_FNS.len() == SCHEMA_VERSION as usize + 1, "There is a mismatch between the number of DDB update functions and the current schema version. This should have been a compilation error.");

    let mut matches = Command::new("indielinks-schemas")
        .version(crate_version!())
        .author(crate_authors!())
        .about("Creating the schema for bookmarks in the Fediverse.")
        .long_about("Create or update the indielinks datastore schema")
        .arg(
            Arg::new("debug")
                .short('D')
                .long("debug")
                .num_args(0)
                .action(ArgAction::SetTrue)
                .env("INDIELINKS_SCHEMAS_DEBUG")
                .help("produce debug output"),
        )
        .arg(
            Arg::new("plain")
                .short('p')
                .long("plain")
                .num_args(0)
                .action(ArgAction::SetTrue)
                .env("INDIELINKS_SCHEMAS_PLAIN")
                .help("log in human-readable format, not JSON/structured logging"),
        )
        .arg(
            Arg::new("quiet")
                .short('q')
                .long("quiet")
                .num_args(0)
                .action(ArgAction::SetTrue)
                .env("INDIELINKS_SCHEMAS_QUIET")
                .help("produce only error output"),
        )
        .arg(
            Arg::new("verbose")
                .short('v')
                .long("verbose")
                .num_args(0)
                .action(ArgAction::SetTrue)
                .env("INDIELINKS_SCHEMAS_VERBOSE")
                .help("produce prolix output"),
        )
        .subcommand(
            Command::new("ddb")
                .about("Create the DynamoDB tables & secondary indicies needed by indielinks")
                .arg(
                    Arg::new("creds")
                        .short('c')
                        .long("creds")
                        .num_args(1)
                        .env("INDIELINKS_SCHEMAS_CREDS")
                        .value_parser(value_parser!(Credentials)),
                )
                .arg(
                    Arg::new("location")
                        .index(1)
                        .value_parser(value_parser!(DynamoLocation))
                        .required(true)
                        .help("Network location of the DynamoDB cluster")
                        .long_help(
                            "Network location of the DynamoDB/ScyllaDB cluster.

Specify as either an AWS region ('us-west-2', e.g.) or as an URL ('http://localhost:8042, e.g.)",
                        )
                        .env("INDIELINKS_SCHEMAS_LOCATION"),
                ),
        )
        .subcommand(
            Command::new("scylla")
                .about("Create the ScyllaDB keyspace, tables, indicies & materialized views needed by indielinks")
                .arg(
                    Arg::new("creds")
                        .short('c')
                        .long("creds")
                        .help("Specify credentals as \"USERNAME,PASSWORD\"")
                        .num_args(1)
                        .env("INDIELINKS_SCHEMAS_CREDS")
                        .value_parser(value_parser!(Credentials)),
                )
                .arg(
                    Arg::new("translation")
                        .short('t')
                        .help("Specify an address translation as \"FROM:TO\"")
                        .long_help("Can be handy with either NAT or Docker & may be given more than once.

For each node in the cluster, give this argument once, specify it as local/internal address, comma, address as viewed from where this program is being run.")
                        .action(ArgAction::Append)
                        .value_parser(value_parser!(Translation))
                )
                .arg(
                    Arg::new("host")
                        .num_args(1..)
                        .value_parser(value_parser!(SocketAddr))
                        .required(true))
        )
        .subcommand(
            Command::new("secrets")
                .about("Create secrets for this installation; store them in the confguration file")
                .arg(
                    Arg::new("file")
                        .help("Path to configuration file containing replacement parameters PEPPERS and SIGNINGKEYS")
                        .value_parser(value_parser!(PathBuf))
                        .required(true)
                )
        )
        .get_matches();

    configure_logging(
        matches.get_flag("debug"),
        matches.get_flag("verbose"),
        matches.get_flag("quiet"),
        matches.get_flag("plain"),
    )?;

    info!("indielinks-schemas {}", crate_version!());

    match matches.remove_subcommand() {
        Some((name, mut matches)) => match name.as_str() {
            "ddb" => {
                let creds = matches.remove_one::<Credentials>("creds");
                let location =
                    matches.remove_one::<DynamoLocation>("location").unwrap(/* required */);
                let client = create_dynamodb_client(&location, creds.as_ref())
                    .await
                    .context(DdbClientSnafu)?;
                let to_apply = get_current_dynamodb_schema_version(&client)
                    .await
                    .context(DdbSchemaVersionSnafu)?
                    .map(|i| i + 1)
                    .unwrap_or(0) as usize;
                let _ = iter(DDB_FNS[to_apply..].iter())
                    .then(|f| f(client.clone()))
                    .collect::<Vec<StdResult<_, _>>>()
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>>>()?;
                info!("DynamoDB configured.");
                Ok(())
            }
            "scylla" => {
                let creds = matches.remove_one::<Credentials>("creds");
                let hosts = matches.remove_many::<SocketAddr>("host").unwrap(/* required */);
                let translations = matches
                    .remove_many::<Translation>("translation")
                    .map(|t| t.into_iter().map(|x| x.0));

                let client = Arc::new(
                    create_scylla_client(hosts, creds.as_ref(), translations)
                        .await
                        .context(ScyllaClientSnafu)?,
                );
                // Since the keyspace won't exist in a new database, attempt to set it in
                // `get_current_scylla_schema_version()
                let to_apply = get_current_scylla_schema_version(client.deref())
                    .await
                    .context(ScyllaSchemaVersionSnafu)?
                    .map(|i| i + 1)
                    .unwrap_or(0) as usize;
                info!("current schema version: {to_apply}");
                let _ = iter(CQL_SCHEMAS[to_apply..].iter())
                    .then(|f| f(client.clone()))
                    .collect::<Vec<StdResult<_, _>>>()
                    .await
                    .into_iter()
                    .collect::<StdResult<Vec<_>, _>>()?;
                info!("ScyllaDB configured.");
                Ok(())
            }
            "secrets" => {
                // Known good because the argument is marked as required.
                let configuration_file = known_good!(matches.remove_one::<PathBuf>("file"));
                generate_secrets(&configuration_file)?;
                info!("Secrets generated & installed.");
                Ok(())
            }
            _ => unimplemented!(/* impossible */),
        },
        None => NoSubCommandSnafu.fail(),
    }
}
