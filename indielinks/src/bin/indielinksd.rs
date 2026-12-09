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

//! # indielinks
//!
//! Bookmarking in the Fediverse.
//!
//! # Introduction
//!
//! indielinks is a federated bookmarking service that supports [ActivityPub].
//!
//! [ActivityPub]: https://www.w3.org/TR/activitypub/#server-to-server-interactions

use std::{
    collections::{HashMap, HashSet},
    env,
    ffi::{CString, OsString},
    fmt::Display,
    fs::{self, OpenOptions},
    future::IntoFuture,
    io,
    os::fd::{AsFd, AsRawFd, RawFd},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard,
    },
};

use axum::{extract::State, response::IntoResponse, routing::get, Router};
use clap::{crate_authors, crate_version, value_parser, Arg, ArgAction, Command};
use errno::Errno;
use governor::Quota;
use http::{header::CACHE_CONTROL, HeaderName, HeaderValue, StatusCode};
use lazy_static::lazy_static;
use libc::{c_int, SIGPIPE, SIG_IGN};
use nonzero::nonzero;
use opentelemetry::{global, KeyValue};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_prometheus_text_exporter::PrometheusExporter;
use snafu::{prelude::*, IntoError, Report};
use tap::Pipe;
use tokio::{
    net::TcpListener,
    signal::unix::{signal, SignalKind},
    sync::{mpsc, Mutex as TokioMutex, Notify},
};
use tonic::transport::Server as TonicServer;
use tower_http::{
    cors::CorsLayer,
    request_id::{MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer},
    set_header::SetResponseHeaderLayer,
    trace::TraceLayer,
};
use tracing::{debug, error, info, warn, Level};
use tracing_subscriber::{
    filter::EnvFilter,
    fmt::{self, MakeWriter},
    layer::SubscriberExt,
    Layer, Registry,
};
use url::Url;

use indielinks_cache::{
    cache::Cache,
    raft::{make_shared_cache_node, Backend as CacheBackend},
    types::NodeId,
};

use indielinks_shared::acct::Account;

use indielinks::{
    actor::make_router as make_actor_router,
    ap_entities::{Actor, Note, PublicKey},
    ap_resolution::ApResolver,
    background_tasks::{self, Backend as TasksBackend, BackgroundTasks, Context},
    bookmarklets::make_router as make_bookmarklets_router,
    cache::GrpcClientFactory,
    client::make_client,
    configuration::{
        Configuration, ConfigurationRepr, HeaderBlacklist, OtelExportConfig, StorageConfig,
    },
    define_metric,
    delicious::make_router as make_delicious_router,
    grpc::{
        make_router as make_cache_router, GrpcService, ACCOUNT_TO_ACTOR, ACTOR_ID_TO_ACTOR,
        KEYID_TO_PUBLIC_KEY, NOTE_ID_TO_NOTE,
    },
    home_timeline::HomeTimelines,
    http::{HostKey, HygienicMakeSpan, HygienicOnRequest, HygienicOnResponse},
    indielinks::Indielinks,
    metrics::check_metric_names,
    metrics_task::produce_metrics,
    ops::make_router as make_ops_router,
    outboxes::UserOutboxes,
    protobuf_interop::protobuf::grpc_service_server::GrpcServiceServer,
    storage::Backend as StorageBackend,
    users::make_router as make_user_router,
    webfinger::webfinger,
};
use uuid::Uuid;

/// The indielinks application error type
///
/// I'm tentatively opting to build this using [Snafu]. This is because, contra my usual approach
/// of designing a module's error type to be fairly small, offerring a few big "buckets" of failure
/// modes (and attaching context to give more detailed information), at the application level I'm
/// going to provide a fairly rich set of errors in the hopes of helping operators. That means
/// a lot of boilerplate for the hand-authored route, and [Snafu] can reduce that.
///
/// [Snafu]: https://docs.rs/snafu/latest/snafu/index.html
///
/// The reader may wonder: why not [anyhow] or [thiserror]? I don't care for [anyhow]'s approach of
/// collapsing various failure modalities into a single entity because it makes it difficult for
/// callers to decide how to proceed. OTOH, I rather like [thiserror]'s approach; I just swung
/// toward [Snafu] due to its support for adding context, which is a very handy feature IMHO.
///
/// [anyhow]: https://docs.rs/anyhow/latest/anyhow/index.html
/// [thiserror]: https://docs.rs/thiserror/latest/thiserror/index.html
/// [Snafu]: https://docs.rs/snafu/latest/snafu/index.html
///
/// Note that I do not derive the [Debug] trait for this error. This is because `main()` returns
/// `Result<(), Error>`. For this to work, `Result<(), Error>` must implement
/// [std::process::Termination], which has a blanket implementation for `Result<T, E>`, so long as
/// `T` implements `Termination` (which `()` does) and `E` implements `Debug`. Should the `E`
/// variant be returned, the Rust runtime uses the `Debug` implementation to produce an error
/// message on stderr. The derived implementation of `Debug` is not very readable, and in the
/// presence of a backtrace, verbose as well. Therefore, I'm implementating it "by hand", as well as
/// judiciously removing backtraces where they don't provide useful information.
///
/// One might wonder, why not handle the error message ourselves, and use [std::process::exit] to
/// produce a suitable exit code? Well: "no destructors on the current stack or any other thread’s
/// stack will be run. If a clean shutdown is needed it is recommended to only call this function at
/// a known point where there are no more destructors left to run; or, preferably, simply return a
/// type implementing Termination".
#[derive(Snafu)]
pub enum Error {
    #[snafu(display("failed to assemble the application state prior to serving requests"))]
    ApplicationState {
        source: indielinks::indielinks::Error,
    },
    #[snafu(display("While serving {asset:?}: {source}"))]
    Asset {
        asset: PathBuf,
        source: std::io::Error,
    },
    #[snafu(display("{asset:?} was requested, but not found"))]
    AssetNotFound { asset: PathBuf },
    #[snafu(display("Failed to shut-down background task processing: {source}"))]
    BackgroundShutdown { source: background_tasks::Error },
    #[snafu(display("Failed to setup background task processing: {source}"))]
    BackgroundTasks { source: background_tasks::Error },
    #[snafu(display("Failed to bind to localhost: {source}"))]
    Bind { source: std::io::Error },
    #[snafu(display("Failed to create the CacheNode: {source}"))]
    CacheNode {
        source: indielinks_cache::raft::Error,
    },
    #[snafu(display("Failed to change directory: {source}"))]
    Changedir { source: std::io::Error },
    #[snafu(display("Failed to create an HTTP client: {source}"))]
    Client { source: indielinks::client::Error },
    #[snafu(display("Unable to read configuration file: {source}"))]
    ConfigNotFound {
        pth: PathBuf,
        source: std::io::Error,
    },
    #[snafu(display("Error parsing configuration file: {source}"))]
    ConfigParse {
        pth: PathBuf,
        source: toml::de::Error,
    },
    #[snafu(display("failed to read the configuration file"))]
    ConfigRead {
        pth: PathBuf,
        source: std::io::Error,
    },
    #[snafu(display("Couldn't resolve the present working directory: {source}"))]
    CurrentDir { source: std::io::Error },
    #[snafu(display("Failed to connect to DynamoDB: {source}"))]
    Dynamo { source: indielinks::dynamodb::Error },
    #[snafu(display("Failed to parse RUST_LOG: {source}"))]
    EnvFilter {
        source: tracing_subscriber::filter::FromEnvError,
    },
    #[snafu(display("Failed to fork the indielinks process: errno={errno}"))]
    Fork { errno: errno::Errno },
    #[snafu(display("Failed to lock the indielinks lock file: errno={errno}"))]
    LockFile { errno: errno::Errno },
    #[snafu(display("Failed to open the indielinks log file: {source}"))]
    LogFile { source: std::io::Error },
    #[snafu(display("Failed to HUP the logfile: {source}"))]
    LogHup {
        source: tokio::sync::mpsc::error::SendError<PathBuf>,
    },
    #[snafu(display("While building the OLTP exporter, {source}"))]
    OltpExporer {
        source: opentelemetry_otlp::ExporterBuildError,
    },
    #[snafu(display("Failed to open the indielinks lock file: errno={errno}"))]
    OpenLockFile { errno: errno::Errno },
    #[snafu(display("Schema check failure: {source}"))]
    SchemaCheck { source: indielinks::storage::Error },
    #[snafu(display("Failed to fork the indielinks process a second time: errno={errno}"))]
    SecondFork { errno: errno::Errno },
    #[snafu(display("While resetting signal {signum}, {errno}"))]
    Sigaction { signum: c_int, errno: Errno },
    #[snafu(display("While resetting the process signal mask, {errno}"))]
    Sigprocmask { errno: Errno },
    #[snafu(display("Failed to set the tracing subscriber: {source}"))]
    Subscriber {
        source: tracing::subscriber::SetGlobalDefaultError,
    },
    #[snafu(display("Failed to connect to SycllaDB: {source}"))]
    Syclla {
        #[snafu(source(from(indielinks::scylla::Error, Box::new)))]
        source: Box<indielinks::scylla::Error>,
    },
    #[snafu(display("Negative timeout specified"))]
    Timeout { source: chrono::OutOfRangeError },
    #[snafu(display("Failed to instantiate a Tokio runtime: {source}"))]
    TokioRuntime { source: std::io::Error },
    #[snafu(display("Failed to write the indielinks PID file: errno={errno}"))]
    WritePid { errno: errno::Errno },
}

impl std::fmt::Debug for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", Report::from_error(self))
    }
}

type Result<T> = std::result::Result<T, Error>;

type StdResult<T, E> = std::result::Result<T, E>;

static DEFAULT_LOCALSTATEDIR: &str = ".";

static SCHEMA_VERSION: u32 = 0;

/// The execution environment into which this instance has been deployed
#[derive(Clone, Debug, Default)]
pub enum DeploymentEnvironment {
    #[default]
    Development,
    /// Local installation
    Local,
    Staging,
    Production,
}

impl Display for DeploymentEnvironment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                DeploymentEnvironment::Development => "development",
                DeploymentEnvironment::Local => "local",
                DeploymentEnvironment::Staging => "staging",
                DeploymentEnvironment::Production => "production",
            }
        )
    }
}

#[derive(Clone, Debug)]
pub struct DeploymentEnvironmentParser;

impl clap::builder::TypedValueParser for DeploymentEnvironmentParser {
    type Value = DeploymentEnvironment;

    fn parse_ref(
        &self,
        _cmd: &crate::Command,
        _arg: Option<&crate::Arg>,
        value: &std::ffi::OsStr,
    ) -> std::result::Result<Self::Value, clap::Error> {
        use clap::error::ErrorKind;
        match value
            .to_str()
            .ok_or(clap::Error::new(ErrorKind::InvalidValue))?
            .to_lowercase()
            .as_str()
        {
            "dev" | "development" => Ok(DeploymentEnvironment::Development),
            "local" | "desktop" => Ok(DeploymentEnvironment::Local),
            "stg" | "staging" => Ok(DeploymentEnvironment::Staging),
            "prod" | "production" => Ok(DeploymentEnvironment::Production),
            _ => Err(clap::Error::new(ErrorKind::InvalidValue)),
        }
    }
}

impl clap::builder::ValueParserFactory for DeploymentEnvironment {
    type Parser = DeploymentEnvironmentParser;

    fn value_parser() -> Self::Parser {
        DeploymentEnvironmentParser
    }
}

/// Logging-related options read from the command line or the environment
struct LogOpts {
    pub daemon: bool,
    pub plain: bool,
    pub level: Level,
}

impl LogOpts {
    fn new(matches: &clap::ArgMatches) -> LogOpts {
        LogOpts {
            daemon: !matches.get_flag("no-daemon"),
            plain: matches.get_flag("plain"),
            level: match (
                matches.get_flag("debug"),
                matches.get_flag("verbose"),
                matches.get_flag("quiet"),
            ) {
                (true, _, _) => Level::TRACE,
                (false, true, _) => Level::DEBUG,
                (false, false, true) => Level::ERROR,
                (_, _, _) => Level::INFO,
            },
        }
    }
}

/// Configuration options read from the CLI (or the environment)
struct CliOpts {
    pub instance_id: Uuid,
    pub log_opts: LogOpts,
    pub cfg: Option<PathBuf>,
    pub local_statedir: PathBuf,
    pub no_chdir: bool,
    pub deploy_env: DeploymentEnvironment,
}

impl CliOpts {
    fn new(matches: clap::ArgMatches) -> Result<CliOpts> {
        let here = env::current_dir().context(CurrentDirSnafu)?;
        Ok(CliOpts {
            instance_id: matches
                .get_one::<Uuid>("instance-id")
                .cloned()
                .unwrap_or(Uuid::new_v4()),
            log_opts: LogOpts::new(&matches),
            cfg: matches
                .get_one::<PathBuf>("config")
                .cloned()
                .map(|p| here.join(p)),
            local_statedir: matches
                .get_one::<PathBuf>("local-state")
                .unwrap_or(&PathBuf::from_str(DEFAULT_LOCALSTATEDIR).unwrap())
                .clone(),
            no_chdir: matches.get_flag("no-chdir"),
            deploy_env: matches
                .get_one::<DeploymentEnvironment>("deploy-env")
                .cloned()
                .unwrap_or(Default::default()),
        })
    }
}

/// Parse the indielinks configuration file
fn parse_config(cfg: &Option<PathBuf>) -> Result<Configuration> {
    let (pth, defaulted) = cfg.as_ref().map_or_else(
        || (PathBuf::from("/etc/indielinks.toml"), true),
        |path| (path.clone(), false),
    );

    match fs::read_to_string(&pth) {
        Ok(text) => {
            let ConfigurationRepr::V1(configuration) =
                toml::from_str::<ConfigurationRepr>(&text).context(ConfigParseSnafu { pth })?;
            Ok(configuration)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if defaulted {
                // Running with a "default" configuration might seem a bit odd, but as I've noted
                // elsewhere, one of my design goals is operational simplicity; if you've got a
                // build, I want you to be able to run with without having to fuss around with
                // configuration files, if only to poke at the thing with `curl`.
                warn!(
                    "indielinks is running with a default configuration. \
                     This is only suitable for testing/debugging, since keys will be \
                     randomly generated and not recoverable or preserved."
                );
                Ok(Configuration::default())
            } else {
                Err(ConfigNotFoundSnafu { pth }.into_error(err))
            }
        }
        Err(err) => Err(ConfigReadSnafu { pth }.into_error(err)),
    }
}

/// A tracing-compatible, "reopenable" log file
///
/// I need a thing that implements [MakeWriter] to hand-off to a tracing [Layer]. [MakeWriter], in
/// turn, returns a thing that implements [std::io::Write] that is valid for some lifetime 'a.
///
/// Now, [MakeWriter] is implemented on `Arc<W>` or `Mutex<W>` for any `W` that implements
/// [std::io::Write]. The problem is, `Arc<Mutex<W>>` does *not* implement [MakeWriter], even if `W`
/// implements [std::io::Write].
///
/// I could only see two approaches; hand the [Layer] a reference to the thing and keep a reference
/// for myself, and invoke a method on the thing in response to a `SIGHUP`, or hand the thing off to
/// the [Layer] in toto and use some side-band communications channel to tell it to re-open the file
/// in response to a `SIGHUP`.
///
/// I've for the moment gone with the latter since the former would require me to somehow have the
/// thing implement [std::io::Write] *and* be thread-safe.
struct LogFile {
    fd: Arc<Mutex<std::fs::File>>,
}

impl LogFile {
    /// Open a file at `pth`; return a [LogFile] instance along with the send side of a channel
    /// the caller can use to close & re-open the file.
    pub fn open(pth: &Path) -> StdResult<(LogFile, mpsc::Sender<PathBuf>), std::io::Error> {
        let (tx, rx) = mpsc::channel::<PathBuf>(1);
        let fd = OpenOptions::new()
            .create(true)
            .append(true)
            .open(pth)
            .map(|fd| Arc::new(Mutex::new(fd)))?;
        tokio::spawn(LogFile::rehup(fd.clone(), rx));
        Ok((LogFile { fd }, tx))
    }
    /// Close & re-open the file
    async fn rehup(fd: Arc<Mutex<std::fs::File>>, mut rx: mpsc::Receiver<PathBuf>) {
        while let Some(ref pbuf) = rx.recv().await {
            match OpenOptions::new().create(true).append(true).open(pbuf) {
                Ok(f) => *fd.lock().unwrap() = f,
                Err(err) => error!("Failed to open {:?} ({}).", pbuf, err),
            }
        }
    }
}

pub struct MyMutexGuardWriter<'a>(MutexGuard<'a, std::fs::File>);

impl<'a> MakeWriter<'a> for LogFile {
    type Writer = MyMutexGuardWriter<'a>;
    fn make_writer(&'a self) -> Self::Writer {
        MyMutexGuardWriter(self.fd.lock().expect("lock poisoned"))
    }
}

impl io::Write for MyMutexGuardWriter<'_> {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    #[inline]
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }

    #[inline]
    fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.0.write_vectored(bufs)
    }

    #[inline]
    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.0.write_all(buf)
    }

    #[inline]
    fn write_fmt(&mut self, fmt: std::fmt::Arguments<'_>) -> io::Result<()> {
        self.0.write_fmt(fmt)
    }
}

/// Configure indielinks logging
///
/// For now, I'm going to handle logs outside of OTel: if we're running in the foreground (which I
/// anticipate will be the usual case, inside a Docker container), I just want to log to stdout. If
/// we're being run as a daemon, I want to log to file.
///
/// If we're logging to file, return the sender side of a channel that can be used to signal the
/// file to close & re-open itself (in response to a `SIGHUP`, presumably).
///
/// This method can only be invoked once (as it, in turn, calls tracing's
/// [set_global_default](tracing::subscriber::set_global_default)).
#[allow(clippy::type_complexity)]
fn configure_logging(
    logopts: &LogOpts,
    logfile: &Path,
) -> Result<(
    Box<dyn Layer<Registry> + Send + Sync>,
    EnvFilter,
    Option<mpsc::Sender<PathBuf>>,
)> {
    let filter = EnvFilter::builder()
        .with_default_directive(logopts.level.into())
        .from_env()
        .context(EnvFilterSnafu)?;

    // Hmmmm.... I want formatted output, with the following options:
    //
    //               |  -F=false  |  -F=true     |
    //               |------------+--------------|
    // --plain=false |  json,file |  json,stdout |
    // --plain=true  | !json,file | !json,stdout |
    //
    // Thing is, `json()` & `with_writer()` produce `SubscriberBuilder` instances *of
    // different types*. It is for this reason that `Box<dyn Layer<S> + Send + Sync>`
    // implements `Layer`:
    let mut tx = None;
    let formatter: Box<dyn Layer<Registry> + Send + Sync> = if logopts.daemon {
        let (log_file, tx_inner) = LogFile::open(logfile).context(LogFileSnafu)?;
        tx = Some(tx_inner);
        if logopts.plain {
            Box::new(
                fmt::Layer::default()
                    .compact()
                    .with_ansi(false)
                    .with_writer(log_file),
            )
        } else {
            Box::new(
                fmt::Layer::default()
                    .json()
                    .with_current_span(true)
                    .with_writer(log_file),
            )
        }
    } else if logopts.plain {
        Box::new(fmt::Layer::default().compact().with_writer(io::stdout))
    } else {
        Box::new(
            fmt::Layer::default()
                .json()
                .with_current_span(true)
                .with_writer(io::stdout),
        )
    };

    Ok((formatter, filter, tx))
}

define_metric! { "http_requests_total", http_requests_total, Sort::IntegralCounter }
define_metric! { "http_public_requests_total", http_public_requests_total, Sort::IntegralCounter }
define_metric! { "http_public_responses_1xx", http_public_responses_1xx, Sort::IntegralCounter }
define_metric! { "http_public_responses_2xx", http_public_responses_2xx, Sort::IntegralCounter }
define_metric! { "http_public_responses_3xx", http_public_responses_3xx, Sort::IntegralCounter }
define_metric! { "http_public_responses_4xx", http_public_responses_4xx, Sort::IntegralCounter }
define_metric! { "http_public_responses_5xx", http_public_responses_5xx, Sort::IntegralCounter }
define_metric! { "http_public_responses_unknown", http_public_responses_unknown, Sort::IntegralCounter }

/// Middleware for OpenTelemetry metrics (public endpoint)
async fn otel_middleware_public(
    _: State<Arc<Indielinks>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    http_requests_total.add(1, &[]);
    http_public_requests_total.add(1, &[]);

    let response = next.run(request).await;

    match response.status().as_u16() {
        100..=199 => http_public_responses_1xx.add(1, &[]),
        200..=299 => http_public_responses_2xx.add(1, &[]),
        300..=399 => http_public_responses_3xx.add(1, &[]),
        400..=499 => http_public_responses_4xx.add(1, &[]),
        500..=599 => http_public_responses_5xx.add(1, &[]),
        _ => http_public_responses_unknown.add(1, &[]),
    }

    response
}

define_metric! { "http_local_requests_total", http_local_requests_total, Sort::IntegralCounter }
define_metric! { "http_local_responses_1xx", http_local_responses_1xx, Sort::IntegralCounter }
define_metric! { "http_local_responses_2xx", http_local_responses_2xx, Sort::IntegralCounter }
define_metric! { "http_local_responses_3xx", http_local_responses_3xx, Sort::IntegralCounter }
define_metric! { "http_local_responses_4xx", http_local_responses_4xx, Sort::IntegralCounter }
define_metric! { "http_local_responses_5xx", http_local_responses_5xx, Sort::IntegralCounter }
define_metric! { "http_local_responses_unknown", http_local_responses_unknown, Sort::IntegralCounter }

/// Middleware for OpenTelemetry metrics (localhost endpoint)
async fn otel_middleware_local(
    _: State<Arc<Indielinks>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    http_requests_total.add(1, &[]);
    http_local_requests_total.add(1, &[]);

    let response = next.run(request).await;

    match response.status().as_u16() {
        100..=199 => http_local_responses_1xx.add(1, &[]),
        200..=299 => http_local_responses_2xx.add(1, &[]),
        300..=399 => http_local_responses_3xx.add(1, &[]),
        400..=499 => http_local_responses_4xx.add(1, &[]),
        500..=599 => http_local_responses_5xx.add(1, &[]),
        _ => http_local_responses_unknown.add(1, &[]),
    }

    response
}

/// Check this instance's status
///
/// This is [indielinksd]'s implementation of the venerable "healthcheck" endpoint: an HTTP endpoint
/// load balancers, proxies, deployment scripts and operators can scrape to determine the instance's
/// status. Since this is meant to be hit by shell scripts via `curl`, the API is very simple:
///
/// [indielinksd]: crate
///
/// - if the instance is up & taking requests, we'll return status 201 Created and a response body
///   consisting of the string "GOOD"
/// - if the cluster to which this instance belongs has been initialized, we'll return status
///   202 Accepted, and a response body of "READY"
async fn healthcheck(State(state): State<Arc<Indielinks>>) -> (http::StatusCode, String) {
    if state.cache_node.read().await.initialized().await.is_some() {
        (StatusCode::ACCEPTED, "READY".to_owned()) // 202
    } else {
        (StatusCode::CREATED, "GOOD".to_owned()) // 201
    }
}

async fn metrics(State(state): State<Arc<Indielinks>>) -> String {
    let mut output = Vec::new();
    state
        .exporter
        .export(&mut output)
        .expect("Failed to encode Prom metrics");
    String::from_utf8(output).expect("Non UTF-8 Prom exporter response?")
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           front end                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

lazy_static! {
    static ref CONTENT_TYPES: HashMap<OsString, HeaderValue> = {
        HashMap::from([
            (
                "html".to_owned().into(),
                HeaderValue::from_static("text/html"),
            ),
            (
                "css".to_owned().into(),
                HeaderValue::from_static("text/css"),
            ),
            (
                "js".to_owned().into(),
                HeaderValue::from_static("text/javascript"),
            ),
            (
                "wasm".to_owned().into(),
                HeaderValue::from_static("application/wasm"),
            ),
        ])
    };
}

define_metric! { "frontend.asset.successes", frontend_asset_successes, Sort::IntegralCounter }
define_metric! { "frontend.asset.404s", frontend_asset_404s, Sort::IntegralCounter }
define_metric! { "frontend.asset.failures", frontend_asset_failures, Sort::IntegralCounter }

/// Read the front-end asset `asset` from `assets`
///
/// We only serve plain files from the top level of the assets directory; anything else (in
/// particular, anything containing parent references) is treated as "not found".
fn read_asset(assets: &Path, asset: &Path) -> Result<Vec<u8>> {
    let mut components = asset.components();
    match (components.next(), components.next()) {
        (Some(std::path::Component::Normal(_)), None) => {
            fs::read(assets.join(asset)).map_err(|err| {
                if err.kind() == io::ErrorKind::NotFound {
                    AssetNotFoundSnafu { asset }.build()
                } else {
                    AssetSnafu { asset }.into_error(err)
                }
            })
        }
        _ => AssetNotFoundSnafu { asset }.fail(),
    }
}

/// Build an HTTP response for the front-end asset at `file` under `assets`
fn frontend_response(assets: &Path, file: &Path) -> axum::response::Response {
    match read_asset(assets, file) {
        Ok(body) => {
            let mut rsp = axum::response::Response::builder().status(http::StatusCode::OK);
            if let Some(Some(header_value)) = file.extension().map(|ext| CONTENT_TYPES.get(ext)) {
                rsp = rsp.header(http::header::CONTENT_TYPE, header_value);
            }
            frontend_asset_successes.add(
                1,
                // I had at one point tagged this with the requested file, thinking it would be
                // handy for debugging. In fact, under load, it produces a *huge* number of
                // different metrics!
                &[],
            );
            rsp.status(http::StatusCode::OK).body(body.into()).expect(
                "Failed to construct a front-end response. This is a bug & should be investigated",
            )
        }
        Err(Error::AssetNotFound { .. }) => {
            frontend_asset_404s.add(
                1,
                // I had at one point tagged this with the requested file, thinking it would be
                // handy for debugging. In fact, under load, it produces a *huge* number of
                // different metrics!
                &[],
            );
            http::StatusCode::NOT_FOUND.into_response()
        }
        Err(err) => {
            error!("{err:?}");
            frontend_asset_failures.add(
                1,
                // I had at one point tagged this with the requested file, thinking it would be
                // handy for debugging. In fact, under load, it produces a *huge* number of
                // different metrics!
                &[],
            );
            http::StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// Serve the front end's SPA document (`index.html`)
async fn frontend_index(State(assets): State<PathBuf>) -> axum::response::Response {
    frontend_response(&assets, Path::new("index.html"))
}

/// Serve a front-end asset, or 404 if the file doesn't exist
async fn frontend_asset(
    State(assets): State<PathBuf>,
    axum::extract::Path(file): axum::extract::Path<PathBuf>,
) -> axum::response::Response {
    frontend_response(&assets, &file)
}

/// Make the [Router] serving the front end from the origin root
///
/// This is a quick & easy way to deploy [indielinks-fe]: just serve it from this service. `GET /`
/// serves the SPA document (`index.html`), as do the SPA's client-side routes (so that direct
/// navigation & browser refresh work). Its assets (JS & WASM bundles, stylesheet, &c) are served
/// from root URLs; anything else is a 404 -- in particular, unknown API or federation paths must
/// *not* receive the SPA document.
///
/// [indielinks-fe]: https://github.com/sp1ff/indielinks
fn make_frontend_router<S>(assets: PathBuf) -> Router<S> {
    Router::new()
        .route("/", get(frontend_index))
        // Client-side routes used by the current Leptos router (cf. indielinks-fe) This way, if a
        // client requests an URL used by the SPA, it will be re-loaded.
        .route("/s", get(frontend_index))
        .route("/h", get(frontend_index))
        .route("/a", get(frontend_index))
        .route("/u", get(frontend_index))
        .route("/m", get(frontend_index))
        .route("/about", get(frontend_index))
        .route("/docs", get(frontend_index))
        .route("/privacy", get(frontend_index))
        .route("/terms", get(frontend_index))
        .route("/m/profile", get(frontend_index))
        .route("/m/password", get(frontend_index))
        .route("/m/api-keys", get(frontend_index))
        .route("/m/following", get(frontend_index))
        .route("/m/followers", get(frontend_index))
        .route(
            "/{file}",
            get(frontend_asset)
                // Tell people not to cache these assets-- caching can break newly-deployed code.
                .route_layer(SetResponseHeaderLayer::overriding(
                    CACHE_CONTROL,
                    HeaderValue::from_static("no-cache"),
                )),
        )
        .with_state(assets)
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           the server                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Counter for generating request IDs; I realize that a u64 gives me a lot less information than a
/// UUID (the traditional type for request IDs), but I judge it to be enough, as well as more easily
/// readable, and a useful guage of how long the server's been up.
#[derive(Clone, Debug, Default)]
struct RequestIdGenerator {
    counter: Arc<AtomicU64>,
}

impl MakeRequestId for RequestIdGenerator {
    fn make_request_id<B>(&mut self, _request: &axum::extract::Request<B>) -> Option<RequestId> {
        self.counter
            .fetch_add(1, Ordering::SeqCst)
            .to_string()
            .pipe(|s| RequestId::new(HeaderValue::from_str(&s).unwrap(/* known good */)))
            .pipe(Some)
    }
}

/// Make the [Router] that will be accessible to the world
fn make_world_router(state: Arc<Indielinks>, header_blacklist: Option<&HeaderBlacklist>) -> Router {
    let make_span_deny_list = header_blacklist
        .map(|blacklist| blacklist.iter().cloned().collect::<HashSet<HeaderName>>());
    let on_response_deny_list = make_span_deny_list.clone();

    Router::new()
        .route("/healthcheck", get(healthcheck))
        // The front end is mounted at the origin root
        .merge(make_frontend_router(state.assets.clone()))
        .route(
            "/.well-known/webfinger",
            get(webfinger).layer(CorsLayer::permissive()),
        )
        .merge(make_actor_router(state.clone()))
        .nest("/api/v1", make_delicious_router(state.clone()))
        .nest("/api/v1", make_user_router(state.clone()))
        .nest("/bookmarklets", make_bookmarklets_router(state.clone()))
        // Reproducing this diagram from <https://docs.rs/axum/latest/axum/middleware/index.html>
        // because the towwer_http docs
        // <https://docs.rs/tower-http/0.6.2/tower_http/request_id/index.html> are incorrect: we
        // want incoming requests to hit the `SetRequestIdLayer` *first*, so we need to make that
        // the last/outer layer which we apply:
        //
        //                 requests
        //                    |
        //                    v
        // +---------  SetRequestIdLayer      ---------+
        // | +-------      OTEL layer         -------+ |
        // | | +-----      TraceLayer         -----+ | |
        // | | | +--- PropagateRequestIdLayer ---+ | | |
        // | | | |                               | | | |
        // | | | |          handler              | | | |
        // | | | |                               | | | |
        // | | | +--- PropagateRequestIdLayer ---+ | | |
        // | | +-----      TraceLayer         -----+ | |
        // | +-------      OTEL Layer         -------+ |
        // +---------   SetRequestIdLayer     ---------+
        //                    |
        //                    v
        //                responses
        .layer(PropagateRequestIdLayer::new(HeaderName::from_static(
            "x-request-id",
        )))
        .layer(
            TraceLayer::new_for_http()
                // I'd like to make both the tracing level and the blacklist configurable here, but
                // at the the of this writing, I'm rewiring the configuration system in another
                // worktree. I've setup sensible defaults, so I'll leave them off, for now.
                .make_span_with(HygienicMakeSpan::new().with_option_deny_list(make_span_deny_list))
                .on_request(HygienicOnRequest::new())
                .on_response(
                    HygienicOnResponse::new().with_option_deny_list(on_response_deny_list),
                ),
        )
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            otel_middleware_public,
        ))
        .layer(SetRequestIdLayer::new(
            HeaderName::from_static("x-request-id"),
            RequestIdGenerator::default(),
        ))
        .with_state(state)
}

/// Make the [Router] that will only be locally accessible
fn make_local_router(state: Arc<Indielinks>) -> Router {
    Router::new()
        .route("/metrics", get(metrics))
        .nest("/ops/cache", make_cache_router(state.clone()))
        .nest("/ops", make_ops_router(state.clone()))
        .layer(TraceLayer::new_for_http())
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            otel_middleware_local,
        ))
        .with_state(state.clone())
}

pub async fn select_storage(
    config: &StorageConfig,
    node_id: NodeId,
) -> Result<(
    Arc<dyn StorageBackend + Send + Sync>,
    Arc<dyn TasksBackend + Send + Sync>,
    Arc<dyn CacheBackend + Send + Sync>,
)> {
    match config {
        StorageConfig::Scylla {
            credentials,
            hosts,
            translations,
        } => {
            let x = Arc::new(
                indielinks::scylla::Session::new(
                    hosts,
                    credentials.as_ref(),
                    node_id,
                    translations.as_ref().cloned(),
                )
                .await
                .context(SycllaSnafu)?,
            );
            Ok((x.clone(), x.clone(), x.clone()))
        }
        StorageConfig::Dynamo {
            credentials,
            location,
        } => {
            let x = Arc::new(
                indielinks::dynamodb::Client::new(location, credentials, node_id)
                    .await
                    .context(DynamoSnafu)?,
            );
            Ok((x.clone(), x.clone(), x.clone()))
        }
    }
}

/// Serve `indielinks` API requests
#[tracing::instrument(
    skip(opts, cfg, log_file_hup),
    fields(instance_id = %opts.instance_id)
)]
async fn serve(
    opts: CliOpts,
    mut cfg: Configuration,
    log_file_hup: Option<mpsc::Sender<PathBuf>>,
) -> Result<()> {
    std::panic::set_hook(Box::new(|info| error!("Panic detected: {info:#?}")));

    // Produce a future which can be used to signal graceful shutdown, below.
    async fn shutdown_signal(nfy: Arc<Notify>) {
        nfy.notified().await
    }

    let mut sighup = signal(SignalKind::hangup()).unwrap();
    let mut sigkill = signal(SignalKind::terminate()).unwrap();

    let exporter = init_telemetry(cfg.otlp_export.as_ref(), opts.instance_id, opts.deploy_env)?;

    // Loop forever, handling SIGHUPs, until asked to terminate:
    loop {
        let ap_rate_limiter = governor::RateLimiter::keyed(Quota::per_hour(
            cfg.client_configuration.rate_limits.per_hour,
        ))
        .use_middleware(tower_gcra::extractors::KeyedDashmapMiddleware::from(
            cfg.client_configuration
                .rate_limits
                .custom
                .iter()
                .map(|(k, v)| {
                    (
                        HostKey::Host(k.clone()),
                        governor::gcra::Gcra::new(Quota::per_second(*v)),
                    )
                }),
        ));

        let ap_client = make_client(
            &cfg.user_agent,
            true,
            indielinks::http::HostExtractor,
            ap_rate_limiter,
            &cfg.client_exponential_backoff,
            cfg.client_configuration
                .timeout
                .to_std()
                .context(TimeoutSnafu)?,
        )
        .context(ClientSnafu)?;

        let local_rate_limiter = governor::RateLimiter::keyed(Quota::per_hour(
            cfg.local_client_configuration.rate_limits.per_hour,
        ))
        .use_middleware(tower_gcra::extractors::KeyedDashmapMiddleware::from(
            cfg.local_client_configuration
                .rate_limits
                .custom
                .iter()
                .map(|(k, v)| {
                    (
                        HostKey::Host(k.clone()),
                        governor::gcra::Gcra::new(Quota::per_second(*v)),
                    )
                }),
        ));

        let local_client = make_client(
            &cfg.user_agent,
            false,
            indielinks::http::HostExtractor,
            local_rate_limiter,
            &cfg.client_exponential_backoff,
            cfg.local_client_configuration
                .timeout
                .to_std()
                .context(TimeoutSnafu)?,
        )
        .context(ClientSnafu)?;

        let general_purpose_rate_limiter = governor::RateLimiter::keyed(Quota::per_hour(
            cfg.general_purpose_client_configuration
                .rate_limits
                .per_hour,
        ))
        .use_middleware(tower_gcra::extractors::KeyedDashmapMiddleware::from(
            cfg.general_purpose_client_configuration
                .rate_limits
                .custom
                .iter()
                .map(|(k, v)| {
                    (
                        HostKey::Host(k.clone()),
                        governor::gcra::Gcra::new(Quota::per_second(*v)),
                    )
                }),
        ));

        let general_purpose_client = make_client(
            &cfg.user_agent,
            false,
            indielinks::http::HostExtractor,
            general_purpose_rate_limiter,
            &cfg.client_exponential_backoff,
            cfg.general_purpose_client_configuration
                .timeout
                .to_std()
                .context(TimeoutSnafu)?,
        )
        .context(ClientSnafu)?;

        // Re-build our database connections each pass, in case configuration values have changed:
        let (storage, tasks, cache) =
            select_storage(&cfg.storage_config, cfg.raft_config.this_node).await?;

        // Validate the datastore schema ASAP:
        let instance_state = storage
            .validate_schema_version(SCHEMA_VERSION)
            .await
            .context(SchemaCheckSnafu)?;

        // This will need to be re-thought as the number (and types) of caches grows, but for now:
        let cache_node = make_shared_cache_node(cache.clone(), &cfg.raft_config, GrpcClientFactory)
            .await
            .context(CacheNodeSnafu)?;

        // Alright-- setup shared state for the web service itself:
        let actors = Arc::new(Cache::<GrpcClientFactory, Url, Actor>::new(
            ACTOR_ID_TO_ACTOR,
            cache_node.clone(),
        ));
        let notes = Arc::new(Cache::<GrpcClientFactory, Url, Note>::new(
            NOTE_ID_TO_NOTE,
            cache_node.clone(),
        ));
        let handles = Arc::new(Cache::<GrpcClientFactory, Account, Actor>::new(
            ACCOUNT_TO_ACTOR,
            cache_node.clone(),
        ));
        let public_keys = Arc::new(Cache::<GrpcClientFactory, Url, PublicKey>::new(
            KEYID_TO_PUBLIC_KEY,
            cache_node.clone(),
        ));
        let ap_resolver = Arc::new(ApResolver::new(
            cfg.public_origin.clone(),
            ap_client.clone(),
            storage.clone(),
            actors.clone(),
            notes.clone(),
            handles.clone(),
            public_keys.clone(),
        ));

        let home_timelines = Arc::new(TokioMutex::new(HomeTimelines::new(nonzero!(256usize))));
        let user_outboxes = Arc::new(TokioMutex::new(UserOutboxes::new(nonzero!(256usize))));

        // Setup background task processing. This, too, is subject to configuration. `nosql_tasks`
        // is a task processing implementation backed by our datastore.
        let force_read = Arc::new(Notify::new());
        let nosql_tasks = Arc::new(BackgroundTasks::new(tasks, force_read.clone()));
        // Save a reference to it for use by our web-service:
        let task_sender = nosql_tasks.clone();
        // Setup the context for our tasks
        let context = Context {
            origin: cfg.public_origin.clone(),
            ap_client: ap_client.clone(),
            local_client: local_client.clone(),
            general_purpose_client: general_purpose_client.clone(),
            storage: storage.clone(),
            cache_node: cache_node.clone(),
            ap_resolver: ap_resolver.clone(),
            home_timelines: home_timelines.clone(),
        };
        // Move `nosql_tasks` into a new `Processor`, which lets us shut down background task
        // processing in an orderly manner:
        let task_processor = background_tasks::new(
            nosql_tasks,
            context,
            Some(cfg.background_tasks.clone()),
            force_read,
        )
        .context(BackgroundTasksSnafu)?;

        let metrics_nfy = Arc::new(Notify::new());
        let metrics_handle = tokio::task::spawn(produce_metrics(
            metrics_nfy.clone(),
            actors.clone(),
            notes.clone(),
            handles.clone(),
            public_keys.clone(),
        ));

        let state = Arc::new(
            Indielinks::new(
                opts.instance_id,
                instance_state,
                storage,
                exporter.clone(),
                ap_client,
                local_client,
                general_purpose_client,
                task_sender,
                cache_node.clone(),
                ap_resolver,
                home_timelines,
                user_outboxes,
                &cfg,
            )
            .await
            .context(ApplicationStateSnafu)?,
        );

        let world_nfy = Arc::new(Notify::new());
        let local_nfy = Arc::new(Notify::new());
        let grpc_nfy = Arc::new(Notify::new());

        let world_server = axum::serve(
            TcpListener::bind(&cfg.public_address)
                .await
                .context(BindSnafu)?,
            make_world_router(state.clone(), cfg.header_blacklist.as_ref()),
        )
        .with_graceful_shutdown(shutdown_signal(world_nfy.clone()));

        let local_server = axum::serve(
            TcpListener::bind(&cfg.private_address)
                .await
                .context(BindSnafu)?,
            make_local_router(state.clone()),
        )
        .with_graceful_shutdown(shutdown_signal(local_nfy.clone()));

        let (mut processor_join_handle, processor_shutdown) = task_processor.into_parts();

        let mut world_server = world_server.into_future();
        let mut local_server = local_server.into_future();

        fn log_on_err<T, E>(x: StdResult<T, E>)
        where
            E: std::error::Error + std::fmt::Debug,
        {
            if let Err(err) = x {
                error!("{:?}", err);
            }
        }

        let mut grpc_server = std::pin::pin!(TonicServer::builder().serve_with_shutdown(
            cfg.raft_grpc_address,
            GrpcServiceServer::new(GrpcService::new(
                cache_node,
                actors,
                notes,
                handles,
                public_keys,
                state.clone()
            )),
            grpc_nfy.notified()
        ));

        tokio::select! {
            // Intentionally not handling these-- the servers *should* never shutdown on their own.
            // That said, if I don't move `world_server` into a Future, it never gets polled.
            _ = &mut world_server => unimplemented!(),
            _ = &mut local_server => unimplemented!(),
            _ = &mut grpc_server => unimplemented!(),
            _ = sighup.recv() => { // Future<Output = Option<()>>
                info!("Received SIGHUP; closing log file & DB connections to re-read configuration.");
                // Signal our axum servers to shut-down...
                metrics_nfy.notify_one();
                world_nfy.notify_one();
                local_nfy.notify_one();
                grpc_nfy.notify_one();
                // & wait for them to complete.
                log_on_err(metrics_handle.await);
                log_on_err(world_server.await);
                log_on_err(local_server.await);
                log_on_err(grpc_server.await);
                // There's not much to be done on failure, nor do we expect a result, but if there
                // _was_ an error of some kind, I'd like to know about it.

                // Cool! Now re-read our
                // configuration:
                cfg = match parse_config(&opts.cfg) {
                    Ok(cfg) => cfg,
                    Err(_) => cfg
                };
                if let Some(ref lfh) = log_file_hup {
                    // We've daemonized and are writing to a log file. Since we're keeping the file
                    // handle open, we'll continue writing to that filesystem entity, even if
                    // someone else (such as, say, `logrotate`) renames it. Such utilities *do*
                    // rename the log file underneath us, they then send a `SIGHUP` to us to signal
                    // us to close & re-open the file (under the same name); this will result in us
                    // writing to the *new* file.
                    lfh.send(cfg.log_file.clone()).await.context(LogHupSnafu)?;
                    info!("Started new log file.");
                }
            }
            _ = sigkill.recv() => { // Future<Output = Option<()>>
                info!("Received SIGKILL; terminating.");
                // That's it-- we're outta here. Signal our axum servers to shut-down...
                metrics_nfy.notify_one();
                world_nfy.notify_one();
                local_nfy.notify_one();
                grpc_nfy.notify_one();
                // wait for our axum servers to complete...
                log_on_err(metrics_handle.await);
                log_on_err(world_server.await);
                log_on_err(local_server.await);
                log_on_err(grpc_server.await);
                // and shut-down our background processor:
                processor_shutdown.notify_one();
                // There's not much to be done on failure here, but if there is a problem, I'd like
                // to at least know:
                match tokio::time::timeout(std::time::Duration::from_secs(5), processor_join_handle)
                    .await {
                        Ok(Err(err)) => error!("Failed to shut-down the event processor: {:?}", err),
                        Err(err) => error!("Failed waiting to shut-down the event processor: {:?}", err),
                        _ => ()
                    };
                break;
            }
            res = &mut processor_join_handle => {
                // This shouldn't happen!
                error!("The background task processor exited early with {:?}; shutting-down.", res);
                // 🤷 OK, well, not much to be done, here, except to signal our axum serverse to shutdown...
                metrics_nfy.notify_one();
                world_nfy.notify_one();
                local_nfy.notify_one();
                // wait for them...
                log_on_err(metrics_handle.await);
                log_on_err(world_server.await);
                log_on_err(local_server.await);
                log_on_err(grpc_server.await);
                // and bail.
                break;
            },
        }; // End tokio::select!.
    } // End loop.

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                    main() & process startup                                    //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Initialize telemetry
///
/// <div class="warning">
///
/// This method must be invoked from inside the Tokio runtime, but before any instruments are
/// accessed.
///
/// </div>
///
/// Initialize indielinks telemetry. Return an exporter that can be used to implement a `/metrics`
/// endpoint.
///
/// # Implementation Notes
///
/// OTel is complex, and IMHO poorly documented. It's not that there isn't documentation, it's more
/// that the extant documentation uses a lot of colloquial terms for very specific purposes and does
/// a poor job of explaining those purposes to the non-initiate. All quotes below are from the Open
/// Telemetry SDK [docs].
///
/// [docs]: https://docs.rs/opentelemetry_sdk/latest/opentelemetry_sdk/index.html
///
/// To produce metrics, e.g., I apparently need a "meter provider", and that is a part of the SDK.
/// All "meters" produced by a given meter provider will "be associated with the same Resource, have
/// the same Views applied to them, and have their produced metric telemetry passed to the
/// configured MetricReaders."
///
/// OK... a "resource" is "an immutable representation of the entity producing telemetry as
/// attributes," so I guess I want a resource for the `indielinks` service itself, perhaps along
/// with other resources corresponding to different library crates (?)
///
/// A "view" is "used to customize the metrics that are output by the SDK." Apparently, views
/// can be applied post-facto (i.e. after the code is instrumented) to do things like customize
/// which attributes get reported, modify aggregation, or even drop entire metrics.
///
/// A "metric reader" is "the interface used between the SDK and an exporter." Huh.
fn init_telemetry(
    collector_config: Option<&OtelExportConfig>,
    instance_id: Uuid,
    deploy_env: DeploymentEnvironment,
) -> Result<PrometheusExporter> {
    check_metric_names();
    let old_school_exporter = PrometheusExporter::new();

    let mut provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
        .with_resource(
            opentelemetry_sdk::Resource::builder_empty()
                .with_attribute(KeyValue::new("service.name", "indielinks"))
                .with_attribute(KeyValue::new(
                    "service.instance.id",
                    format!("{instance_id}"),
                ))
                .with_attribute(KeyValue::new(
                    "deployment.environment.name",
                    format!("{deploy_env}"),
                ))
                // Nb. think carefully about the attributes attached, here. In AWS, each new
                // attribute *value* creates a new metric for billing purposes. For instance, I
                // initially tagged all metrics with the crate version-- seems handy, right? Except
                // that every time I deployed to AWS, this would create a completely new set of
                // metrics.
                .build(),
        )
        .with_reader(old_school_exporter.clone());

    if let Some(config) = collector_config {
        info!("Configuring OTLP export to {config:?}");
        let otlp_exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_endpoint(config.endpoint.as_str())
            .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
            .build()
            .context(OltpExporerSnafu)?;

        let mut reader = opentelemetry_sdk::metrics::PeriodicReader::builder(otlp_exporter);
        if let Some(interval) = config.interval {
            reader = reader.with_interval(interval);
        }
        let reader = reader.build();

        provider = provider.with_reader(reader);
    }

    let provider = provider.build();
    global::set_meter_provider(provider);

    Ok(old_school_exporter)
}

/// Make this process into a System V-style daemon
///
/// # Introduction
///
/// [indielinksd](crate) may be run as a _daemon_: a process that runs in the background, quietly rendering
/// services to other programs. "A daemon is a service process that runs in the background and
/// supervises the system or provides functionality to other processes. Traditionally, daemons are
/// implemented following a scheme originating in SysV Unix. Modern daemons should follow a simpler
/// yet more powerful scheme (here called 'new-style' daemons), as implemented by systemd(1)."--
/// [daemon(7)]
///
/// [daemon(7)]: https://man7.org/linux/man-pages/man7/daemon.7.html
///
/// This function implements the SysV-style daemonization protocol. Perhaps at a later date, I'll
/// implement "new-style" daemonization instead of or in addition to this. I choose System V-style
/// daemonization because systemd can handle SysV-style daemons, whereas implementing "new-style"
/// daemonization ties you to systemd AFAICT.
///
/// # Preamble
///
/// There's an issue with the interaction between forking & the tokio runtime-- tokio will spin-up a
/// thread pool, and threads do not mix well with `fork()`. The trick is to fork this process
/// *before* starting-up the Tokio runtime.
///
/// Also, the reader may object that this could all be handled by the
/// [daemonize](https://docs.rs/daemonize) crate. I chose not to introduce another dependency just
/// for the sake of a single function, and in any event, I learned a lot about process management
/// while doing so & wound up choosing to do a few things differently, anyway.
///
/// # Details
///
/// This function will:
///
/// 1. Close all open file descriptors except standard input, output & error, as well as the
///    file descriptor in use by the "bootstrapping" log file. This process' file descriptors
///    will be inherited by the child processes created when we fork, and we don't want to
///    maintain them. The child process can then re-open any that it needs for its work.
///
/// 2. Reset all signal handlers to their default (note that `SIGKILL` and `SIGSTOP` may not be
///    changed)
///
/// 3. Reset the process signal mask via `sigprocmask()`
///
/// 4. The [daemon(7)] man page lists "sanitizing the environment block" as the next step;
///    [indielinksd](crate) doesn't do anything in this regard.
///
/// We next dissassociate this process from it's controlling terminal & make sure it cannot acquire
/// a new one. This, AFAIU, is to disconnect us from any job control associated with that terminal,
/// and in particular to prevent us from being disturbed when & if that terminal is closed (I'm
/// still hazy on the details, but at least the session leader (and perhaps it's descendants) will
/// be sent a `SIGHUP` in that eventuality). This is done by:
///
/// 5. calling `fork()`
///
/// 6. in the child process, call `setsid()` to detach from any terminal and create an independent
///    session
///
/// 7. `fork()` a second time, ensuring that we can never re-acquire a terminal
///
/// 8. In the first child process, `exit()`, so that the second child, which will become the actual
///    daemon, is re-parented to PID 1
///
/// 9. Connect standard input, output & error to `/dev/null`
///
/// 10. Reset the process umask to 0 ("so that the file modes passed to open(), mkdir() and suchlike
///     directly control the access mode of the created files and directories")
///
/// 11. Change the current directory to `/` ("in order to avoid that the daemon involuntarily blocks
///     mount points from being unmounted")
///
/// 12. Write the PID file
///
/// 13. Drop privileges, if applicable
///
/// The man page then calls for the daemon process to notify the original process that it has
/// successfully completed in an application-specific manner (though unamed pipes are suggested).
/// This is not currently implemented.
///
/// Further reading:
///
/// - [Process Control](https://web.archive.org/web/20110817050603/http://www.steve.org.uk/Reference/Unix/faq_2.html)
/// - [Unix Daemon Server Programming](http://www.enderunix.org/docs/eng/daemon.html)
/// - [SIGHUP](https://en.wikipedia.org/wiki/SIGHUP)
fn daemonize(local_statedir: &Path, no_chdir: bool, log_fd: RawFd) -> Result<()> {
    use errno::errno;
    use libc::{
        close, dup, exit, fdopen, fflush, fork, getdtablesize, getpid, lockf, open, setsid,
        sigaction, sigemptyset, sigprocmask, sigset_t, umask, write, F_TLOCK, SIGKILL, SIGSTOP,
        SIG_DFL, SIG_SETMASK,
    };
    use std::os::unix::ffi::OsStringExt;

    unsafe {
        // Start by closing all open file descriptors (other than stdin, stdout, stderr, and the log
        // fd):
        let mut i = getdtablesize() - 1;
        while i > 2 {
            if i != log_fd {
                close(i);
            }
            i -= 1;
        }

        // Next, reset all signal handlers:
        let mut mask: sigset_t = std::mem::zeroed();
        sigemptyset(&mut mask);

        let sa = sigaction {
            sa_sigaction: SIG_DFL,
            sa_mask: mask,
            sa_flags: 0,
            sa_restorer: None,
        };

        for signum in 1..=libc::SIGSYS {
            if signum != SIGKILL
                && signum != SIGSTOP
                && signum != SIGPIPE // See below
                && sigaction(signum, &sa, std::ptr::null_mut()) != 0
            {
                return SigactionSnafu {
                    signum,
                    errno: errno(),
                }
                .fail();
            }
        }

        // I'm handling `SIGPIPE` a little differently, and I'm not sure how I feel about it. The
        // default action is immediate termination, which seems bad (the process just disappears,
        // with nothing in the log to indicate what happened). This will just restore the default
        // Rust behavior (ignore it) (see <https://github.com/rust-lang/rust/pull/13158> and
        // <https://github.com/rust-lang/rust/issues/62569>), although there is, at the time of this
        // writing, a good bit of discussion about what the right thing to do is.
        let ignore = sigaction {
            sa_sigaction: SIG_IGN,
            sa_mask: mask,
            sa_flags: 0,
            sa_restorer: None,
        };

        if sigaction(SIGPIPE, &ignore, std::ptr::null_mut()) != 0 {
            return SigactionSnafu {
                signum: SIGPIPE,
                errno: errno(),
            }
            .fail();
        }

        let n = sigprocmask(SIG_SETMASK, &mask, std::ptr::null_mut());
        if 0 != n {
            return SigprocmaskSnafu { errno: errno() }.fail();
        }

        // Removing ourselves from from this process' controlling terminal's job control (if any).
        // Begin by forking; this does a few things:
        //
        // 1. returns control to the shell invoking us, if any
        // 2. guarantees that the child is not a process group leader
        let pid = fork();
        if pid < 0 {
            return ForkSnafu { errno: errno() }.fail();
        } else if pid != 0 {
            // We are the parent process-- exit.
            exit(0);
        }

        // In the last step, we said we wanted to be sure we are not a process group leader. That
        // is because this call will fail if we do. It will create a new session, with us as
        // session (and process) group leader.
        setsid();

        // Since controlling terminals are associated with sessions, we now have no controlling tty
        // (so no job control, no SIGHUP when cleaning up that terminal, &c). We now fork again
        // and let our parent (the session group leader) exit; this means that this process can
        // never regain a controlling tty.
        let pid = fork();
        if pid < 0 {
            return SecondForkSnafu { errno: errno() }.fail();
        } else if pid != 0 {
            // We are the parent process-- exit.
            exit(0);
        }

        // We next change the present working directory to avoid keeping the present one in
        // use.
        if !no_chdir {
            std::env::set_current_dir("/").context(ChangedirSnafu)?;
        }

        umask(0);

        // Re-open stdin, stdout & stderr all redirected to /dev/null. `i' will be zero, since "The
        // file descriptor returned by a successful call will be the lowest-numbered file descriptor
        // not currently open for the process"...
        i = open(b"/dev/null\0" as *const [u8; 10] as _, libc::O_RDWR);
        // and these two will be 1 & 2 for the same reason.
        dup(i);
        dup(i);

        // Write our "PID file":
        let pth: PathBuf = local_statedir.join("indielinksd.pid");
        let pth_c = CString::new(pth.into_os_string().into_vec()).unwrap();
        let fd = open(
            pth_c.as_ptr(),
            libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC,
            0o644,
        );
        if lockf(fd, F_TLOCK, 0) < 0 {
            return LockFileSnafu { errno: errno() }.fail();
        }

        let pid = getpid();
        let pid_buf = format!("{pid}").into_bytes();
        let pid_length = pid_buf.len();
        let pid_c = CString::new(pid_buf).unwrap();
        let n = write(fd, pid_c.as_ptr() as *const libc::c_void, pid_length);
        if n < pid_length as isize {
            // if write(fd, pid_c.as_ptr() as *const libc::c_void, pid_length) < pid_length as isize {
            return WritePidSnafu { errno: errno() }.fail();
        }
        let f = fdopen(fd, CString::new("w").unwrap().as_ptr());
        if !f.is_null() {
            fflush(f);
        }
        close(fd);
    }

    info!("indielinksd successfully daemonized.");

    Ok(())
}

/// Transition to async
///
/// As alluded to [above](daemonize), the start-up sequence for indielinks can be a bit touchy:
///
/// 1. if we're to run as a daemon, we need to fork, before starting the async runtime
/// 2. we only configuring logging _after_ starting the async runtime, because, again in the case
///    where we're running as a daemon, the logging facility depends on it
/// 3. we only want to enter `serve()` _after_ spinning-up logging, because it carries-out some
///    interesting logging, and we'd like that instrumented with the instance ID
///
/// This function is step 2 in that list-- it's intended to be invoked via `block_on()` & will
/// configure our logging and then call `serve()`.
#[allow(clippy::type_complexity)]
async fn go_async(
    opts: CliOpts,
    bootstrap_logging_guard: tracing::dispatcher::DefaultGuard,
) -> Result<()> {
    // Read & parse config, create our logging formater & filter (which depend on config).
    fn go_async1(
        opts: &CliOpts,
    ) -> Result<(
        Configuration,
        Box<dyn Layer<Registry> + Send + Sync>,
        EnvFilter,
        Option<mpsc::Sender<PathBuf>>,
    )> {
        // Take care to configure logging *before* we call `serve()` since it's instrumented (if we
        // don't, the span that's created on entry to `serve()` is ignored). Failure to parse at this
        // point is fatal; below, in `serve()`, we fall back to the last "known-good" configuration &
        // keep going.
        let cfg = parse_config(&opts.cfg)?;
        let (formatter, filter, log_file_hup) = configure_logging(&opts.log_opts, &cfg.log_file)?;
        Ok((cfg, formatter, filter, log_file_hup))
    }

    match go_async1(&opts) {
        Ok((cfg, formatter, filter, log_file_hup)) => {
            // Setup the global logger. Nb. this can only be invoked once (will panic on a second
            // invocation)!
            tracing::subscriber::set_global_default(
                Registry::default().with(formatter).with(filter),
            )
            .context(SubscriberSnafu)?;
            // Drop the guard, cleaning-up the bootstrap logger
            drop(bootstrap_logging_guard);

            // At this point we have logging-- huzzah!
            info!(
                "indielinks version {}, instance {} starting. RUST_LOG is {:?}",
                crate_version!(),
                opts.instance_id,
                std::env::var("RUST_LOG")
            );

            serve(opts, cfg, log_file_hup).await
        }
        Err(err) => {
            error!("While configuring logging: {err:?}");
            Err(err)
        }
    }
}

const BOOTSTRAP_LOG: &str = "indielinksd.daemonization.log";

fn main() -> Result<()> {
    // Most of idielinksd's configuration options are read from file; the few command-line options
    // that it accepts govern 1) where to find the configuration file, 2) process startup that takes
    // place before the configuration file is parsed. They all have corresponding environment
    // variables for the sake of convenience when running indielinks in a container.
    let opts = CliOpts::new(
        Command::new("indielinksd")
            .version(crate_version!())
            .author(crate_authors!())
            .about("Bookmarks in the Fediverse")
            .long_about("`indielinks` is a federated social bookmarking service.")
            .arg(
                Arg::new("config")
                    .short('c')
                    .long("config")
                    .num_args(1)
                    .value_parser(value_parser!(PathBuf))
                    .env("INDIELINKS_CONFIG")
                    .help(
                        "path (absolute or relative to the process' current directory) to a \
                       configuration file",
                    ),
            )
            .arg(
                Arg::new("local-state")
                    .short('L')
                    .long("local-state")
                    .num_args(1)
                    .value_parser(value_parser!(PathBuf))
                    .env("INDIELINKS_LOCALSTATEDIR")
                    .help(
                        "path (absolute or relative to the process' current directory) to the \
                         directory in which local state shall be stored (\"/var/run/indielinksd\", e.g.)",
                    ),
            )
            .arg(
                Arg::new("debug")
                    .short('D')
                    .long("debug")
                    .num_args(0)
                    .action(ArgAction::SetTrue)
                    .env("INDIELINKS_DEBUG")
                    .help("produce debug output"),
            )
            .arg(
                Arg::new("deploy-env")
                    .short('d')
                    .long("deploy-env")
                    .num_args(1)
                    .value_parser(value_parser!(DeploymentEnvironment))
                    .env("INDIELINKS_DEPLOYMENT_ENVIRONMENT")
                    .help("The deployment environment in which this instance is running: \
                          development, local, staging or production")
            )
            .arg(
                // I'm not sure if I want to allow this to be set in config. For now, just CLI and env.
                Arg::new("instance-id")
                    .short('I')
                    .long("instance-id")
                    .num_args(1)
                    .value_parser(value_parser!(Uuid))
                    .env("INDIELINKS_INSTANCE_ID")
                    .help("Instance ID (only salient when running in a cluster)")
                    .long_help("Instance ID
A UUID identifying this indielinks instance in a cluster. If not given, a random UUID will be used.")
            )
            .arg(
                Arg::new("no-chdir")
                    .short('C')
                    .long("no-chdir")
                    .num_args(0)
                    .action(ArgAction::SetTrue)
                    .env("INDIELINKS_NO_CHDIR")
                    .help("Do not change directory before daemonizing; ignored if running in foreground")
            )
            .arg(
                Arg::new("no-daemon")
                    .short('F')
                    .long("no-daemon")
                    .num_args(0)
                    .action(ArgAction::SetTrue)
                    .env("INDIELINKS_NO_DAEMON")
                    .help("do not daemonize; remain in foreground"),
            )
            .arg(
                Arg::new("plain")
                    .short('p')
                    .long("plain")
                    .num_args(0)
                    .action(ArgAction::SetTrue)
                    .env("INDIELINKS_PLAIN")
                    .help("log in human-readable format, not JSON/structured logging"),
            )
            .arg(
                Arg::new("quiet")
                    .short('q')
                    .long("quiet")
                    .num_args(0)
                    .action(ArgAction::SetTrue)
                    .env("INDIELINKS_QUIET")
                    .help("produce only error output"),
            )
            .arg(
                Arg::new("verbose")
                    .short('v')
                    .long("verbose")
                    .num_args(0)
                    .action(ArgAction::SetTrue)
                    .env("INDIELINKS_VERBOSE")
                    .help("produce prolix output"),
            )
            .get_matches(),
    )?;

    // Whether we're running as a daemon or not, there are a number of things that can go wrong
    // before we've parsed our configuration file and configured logging for the process. What I'm
    // going to do instead, as suggested at <https://github.com/tokio-rs/tracing/issues/2903>, is
    // setup a *temporary* logger via `set_default()`.
    let bootstrap_logging_guard: tracing::dispatcher::DefaultGuard = if !opts.log_opts.daemon {
        // This case is fairly simple; we'll just log to stderr, at whatever level our command line
        // arguments dictate.
        let bootstrap_subscriber = tracing_subscriber::registry::Registry::default()
            .with(tracing_subscriber::fmt::Layer::default().with_writer(std::io::stderr))
            .with(
                EnvFilter::builder()
                    .with_default_directive(opts.log_opts.level.into())
                    .from_env()
                    .context(EnvFilterSnafu)?,
            );
        let bootstrap_logging_guard = tracing::subscriber::set_default(bootstrap_subscriber);
        debug!("Temporarily logging to stderr while initializing.");
        bootstrap_logging_guard
    } else {
        // There are a number of things that can go wrong in the process of daemonization *after*
        // we've forked this process & lost the terminal to which we could write error messages. For
        // instance:
        //
        //     1) the process doesn't have access to the location at which we're writing the PID
        //     file; this can happen when running it as oneself during development when
        //     LOCALSTATEDIR is configured to, say /usr/local/var
        //
        //     2) the configuration file is given as a relative path; this fails because by the time
        //     we try to open it, we've already cd'd to /tmp
        //
        // If this happens, the child process will simply exit leaving no trace of what went wrong,
        // which is extremely frustrating for the operator.
        //
        // We have no real choice here other than logging to file (since we'll shortly be separating
        // from our tty), but we don't, at this point, know where the log file is configured to be,
        // so we'll just create one in /tmp, and log it's location to stdout, (at level Debug)--
        // that way, if something goes wrong and the operator runs the process with -v or -D,
        // they'll be cued as to where to look.
        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(opts.local_statedir.join(BOOTSTRAP_LOG))
            .context(LogFileSnafu)?;
        let fd = log_file.as_fd().as_raw_fd();

        let bootstrap_subscriber = tracing_subscriber::registry::Registry::default()
            .with(
                tracing_subscriber::fmt::Layer::default()
                    .with_ansi(false)
                    .with_writer(log_file),
            )
            .with(
                EnvFilter::builder()
                    .with_default_directive(opts.log_opts.level.into())
                    .from_env()
                    .context(EnvFilterSnafu)?,
            );
        let bootstrap_logging_guard = tracing::subscriber::set_default(bootstrap_subscriber);
        debug!("Temporarily logging to {BOOTSTRAP_LOG} while daemonizing.");
        if let Err(err) = daemonize(&opts.local_statedir, opts.no_chdir, fd) {
            error!("{err}");
            return Err(err);
        }
        bootstrap_logging_guard
    };

    tokio::runtime::Runtime::new()
        .context(TokioRuntimeSnafu)?
        .block_on(go_async(opts, bootstrap_logging_guard)) // and start our server!
}

#[cfg(test)]
mod test {

    use super::*;

    use tempfile::TempDir;
    use tower::ServiceExt;

    /// Write a minimal front end to a temporary directory & return it (the caller must keep the
    /// [TempDir] alive while exercising the router)
    fn frontend_assets() -> TempDir {
        let dir = TempDir::new().expect("a temporary directory should be created");
        fs::write(dir.path().join("index.html"), "<html>the SPA</html>")
            .expect("index.html should be written");
        fs::write(dir.path().join("style.css"), "body { color: red; }")
            .expect("style.css should be written");
        fs::write(dir.path().join("indielinks-fe.js"), "console.log(1);")
            .expect("the JS bundle should be written");
        fs::write(dir.path().join("indielinks-fe_bg.wasm"), b"\0asm")
            .expect("the WASM bundle should be written");
        dir
    }

    /// Request `uri` from a fresh front-end router serving `assets`
    async fn fetch(assets: &Path, uri: &str) -> axum::response::Response {
        let router: Router = make_frontend_router(assets.to_path_buf());
        router
            .oneshot(
                axum::extract::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .expect("the request should build"),
            )
            .await
            .expect("the router should respond")
    }

    async fn body_string(rsp: axum::response::Response) -> String {
        axum::body::to_bytes(rsp.into_body(), usize::MAX)
            .await
            .map(|body| String::from_utf8(body.to_vec()).expect("the body should be UTF-8"))
            .expect("the body should be readable")
    }

    #[tokio::test]
    async fn root_serves_the_spa_document() {
        let dir = frontend_assets();
        let rsp = fetch(dir.path(), "/").await;
        assert_eq!(rsp.status(), StatusCode::OK);
        assert_eq!(
            rsp.headers().get(http::header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("text/html")),
        );
        assert_eq!(body_string(rsp).await, "<html>the SPA</html>");
    }

    #[tokio::test]
    async fn client_side_routes_serve_the_spa_document() {
        let dir = frontend_assets();
        for route in ["/s", "/h", "/a", "/u"] {
            let rsp = fetch(dir.path(), route).await;
            assert_eq!(rsp.status(), StatusCode::OK, "GET {route}");
            assert_eq!(
                body_string(rsp).await,
                "<html>the SPA</html>",
                "GET {route}"
            );
        }
    }

    #[tokio::test]
    async fn assets_are_served_with_their_content_types() {
        let dir = frontend_assets();
        for (uri, content_type, body) in [
            ("/style.css", "text/css", "body { color: red; }"),
            ("/indielinks-fe.js", "text/javascript", "console.log(1);"),
            ("/indielinks-fe_bg.wasm", "application/wasm", "\0asm"),
        ] {
            let rsp = fetch(dir.path(), uri).await;
            assert_eq!(rsp.status(), StatusCode::OK, "GET {uri}");
            assert_eq!(
                rsp.headers().get(http::header::CONTENT_TYPE),
                Some(&HeaderValue::from_static(content_type)),
                "GET {uri}",
            );
            assert_eq!(body_string(rsp).await, body, "GET {uri}");
        }
    }

    #[tokio::test]
    async fn unknown_paths_are_404s() {
        let dir = frontend_assets();
        for uri in [
            // The retired mount point is gone, without a redirect
            "/fe",
            // Unknown API & federation paths must not receive the SPA document
            "/api",
            "/inbox/nonexistent",
            // Missing assets are simply 404s
            "/nope.js",
        ] {
            let rsp = fetch(dir.path(), uri).await;
            assert_eq!(rsp.status(), StatusCode::NOT_FOUND, "GET {uri}");
            assert_ne!(body_string(rsp).await, "<html>the SPA</html>", "GET {uri}");
        }
    }

    #[tokio::test]
    async fn parent_references_are_404s() {
        let dir = frontend_assets();
        for uri in ["/..", "/..%2F..%2Fetc%2Fpasswd"] {
            let rsp = fetch(dir.path(), uri).await;
            assert_eq!(rsp.status(), StatusCode::NOT_FOUND, "GET {uri}");
        }
    }

    #[tokio::test]
    async fn server_routes_take_precedence_over_the_asset_wildcard() {
        let dir = frontend_assets();
        let router: Router = Router::new()
            .route("/healthcheck", get(|| async { StatusCode::ACCEPTED }))
            .merge(make_frontend_router(dir.path().to_path_buf()));
        let rsp = router
            .oneshot(
                axum::extract::Request::builder()
                    .uri("/healthcheck")
                    .body(axum::body::Body::empty())
                    .expect("the request should build"),
            )
            .await
            .expect("the router should respond");
        assert_eq!(rsp.status(), StatusCode::ACCEPTED);
    }
}
