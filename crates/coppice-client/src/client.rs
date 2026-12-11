//! The client itself: how a base URL, a token and a timeout become a thing
//! you can call endpoints on.

use std::num::NonZeroU32;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use governor::clock::DefaultClock;
use governor::state::direct::NotKeyed;
use governor::state::InMemoryState;
use governor::{middleware::NoOpMiddleware, Quota, RateLimiter};

use crate::credential::{BearerToken, Credential, TokenProvider};
use crate::entity_ref::QuotaEntityRef;
use crate::error::{Error, Result};
use crate::events::{JobEventStream, JobEventWatcher, JobWatcher, WatchOptions};
use crate::follow::{FollowOptions, LogFollower};
use crate::id::{JobId, NodeId};
use crate::pagination::{JobPager, LogPager, TimelinePager, UsagePager};
use crate::paths;
use crate::submit::{abort_chunks, submission_chunks, ChunkedAbortError, ChunkedSubmitError};
use crate::time::Timestamp;
use crate::types::{
    AbortJobRequest, AbortJobResponse, AbortJobsRequest, AbortJobsResponse,
    ConfigureQuotaEntityRequest, ConfigureQuotaEntityResponse, DrainNodeResponse,
    GetAuthConfigResponse, GetAuthorizationResponse, GetClusterOverviewResponse,
    GetCoordinatorStatusResponse, GetJobLogsResponse, GetJobTimelineResponse, GetJobUsageResponse,
    GetNodeResponse, GetNodeUtilizationResponse, GetQuotaEntityResponse, GetSessionResponse,
    HealthzResponse, JobAbortRequest, JobDetail, JobFilter, JobSubmission, ListJobsParams,
    ListJobsResponse, ListNodesResponse, ListQuotaEntitiesResponse, LogsParams, QueryJobsRequest,
    QueryJobsResponse, QueueStats, RemoveNodeResponse, ReplaceJobMetadataRequest,
    ReplaceJobMetadataResponse, SubmitJobsRequest, SubmitJobsResponse, TimelineParams,
    UpdateAuthorizationRequest, UpdateAuthorizationResponse, UpdateJobMetadataRequest,
    UpdateJobMetadataResponse, UsageParams, MAX_ABORT_BODY, MAX_JOBS_PER_QUERY,
    MAX_SUBMISSION_BODY,
};

/// The port a coordinator's client API listens on unless configured
/// otherwise.
pub const DEFAULT_PORT: u16 = 7070;

/// The base URL a client dials when nothing says otherwise: [`DEFAULT_PORT`]
/// on loopback.
///
/// Loopback rather than a wildcard address, because this is the address a
/// client *dials*, and the only coordinator a bare call can reasonably mean is
/// one on this machine. Reaching any other cluster is an explicit act.
pub const DEFAULT_BASE_URL: &str = "http://127.0.0.1:7070";

/// How long one request may take before it is abandoned.
///
/// `reqwest` imposes no timeout of its own, which turns an unreachable or
/// wedged coordinator into a program that hangs forever with no output. Thirty
/// seconds is comfortably above any bounded read or a write's consensus round
/// trip, and well below anyone's patience for a dead endpoint.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// How many requests per second a client sends before it waits, by default.
///
/// A client that pumps pagers or followers as fast as they resume can turn a
/// coordinator into its own worst enemy; ten requests a second is comfortably
/// above anything an interactive session does and well below anything a
/// server should be asked to shrug off. See [`ClientBuilder::rate_limit`].
pub const DEFAULT_RATE_LIMIT_RPS: NonZeroU32 = NonZeroU32::new(10).unwrap();

/// The limiter one client shares between its clones: a single rate, no keys.
type ClientRateLimiter = RateLimiter<NotKeyed, InMemoryState, DefaultClock, NoOpMiddleware>;

/// The response header carrying the serving replica's applied log index.
pub const APPLIED_INDEX_HEADER: &str = "coppice-applied-index";
/// The response header carrying the serving replica's committed log index.
pub const COMMITTED_INDEX_HEADER: &str = "coppice-committed-index";
/// The response header a follower sets to say where the leader is.
pub const LEADER_HEADER: &str = "coppice-leader";

/// The request header carrying a subscription's resume cursor.
///
/// The server honours it ahead of `?cursor=`, because it is what the client
/// actually last processed rather than whatever was baked into the URL when
/// the connection first opened.
pub const LAST_EVENT_ID_HEADER: &str = "last-event-id";

/// The request timeout a job-event subscription carries instead of this
/// client's.
///
/// A `reqwest` timeout covers reading the response body, so the timeout that
/// keeps a wedged endpoint from hanging a program would also cut a
/// subscription off mid-stream — after thirty seconds by default, and rather
/// sooner than a long-lived subscriber expects. There is no per-request way to
/// say "no timeout" (a request-level `None` falls back to the client's), so
/// the exemption is a year: longer than any stream, and still not forever.
///
/// The connect timeout is untouched and still bounds reaching the host.
pub const STREAM_TIMEOUT: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// How fresh a read has to be.
///
/// Every read endpoint has its own default — a list is `Bounded`, a
/// configuration read is `Strong`, a derived series is `Eventual` — so most
/// callers never set this. Reach for it when a read must reflect a write you
/// just made, and prefer [`ReadOptions::at_least`] with the write's
/// `log_index` over `Strong`: it is cheaper and says exactly what you mean.
///
/// Client-authored only — this is a request parameter the server never
/// echoes back — so it is closed with no `Unknown` catch-all.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
)]
#[serde(rename_all = "lowercase")]
#[strum(serialize_all = "lowercase")]
#[non_exhaustive]
pub enum Consistency {
    /// Linearizable: the serving replica confirms leadership first.
    Strong,
    /// Served from this replica's latest applied view, with the staleness
    /// reported in the response headers.
    Bounded,
    /// Served from whatever derived store backs the endpoint; replica-local.
    Eventual,
}

/// The two read-consistency query parameters every read endpoint accepts.
///
/// Attach them to a client with
/// [`Client::with_read_options`](Client::with_read_options), which returns a
/// scoped clone rather than mutating anything:
///
/// ```no_run
/// # async fn go(client: &coppice_client::Client, job: &coppice_client::JobSubmission)
/// #     -> coppice_client::Result<()> {
/// use coppice_client::ReadOptions;
///
/// // Read-your-writes: pair the write's log index with the next read.
/// let submitted = client.submit_job(job).await?;
/// let detail = client
///     .with_read_options(ReadOptions::at_least(submitted.log_index))
///     .job(job.job)
///     .await?;
/// # let _ = detail; Ok(()) }
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct ReadOptions {
    /// Override the endpoint's default consistency class.
    pub consistency: Option<Consistency>,
    /// Serve from a view whose applied index is at least this — the
    /// read-your-writes pair for a write response's `log_index`.
    pub min_index: Option<u64>,
}

impl ReadOptions {
    /// No overrides: every endpoint reads at its own default.
    pub fn new() -> ReadOptions {
        ReadOptions::default()
    }

    /// Read linearizably.
    pub fn strong() -> ReadOptions {
        ReadOptions::new().with_consistency(Consistency::Strong)
    }

    /// Read from the replica's latest applied view.
    pub fn bounded() -> ReadOptions {
        ReadOptions::new().with_consistency(Consistency::Bounded)
    }

    /// Read from whatever derived store backs the endpoint.
    pub fn eventual() -> ReadOptions {
        ReadOptions::new().with_consistency(Consistency::Eventual)
    }

    /// Read from a view that has applied at least `index` — the
    /// read-your-writes idiom, paired with a write response's `log_index`.
    pub fn at_least(index: u64) -> ReadOptions {
        ReadOptions::new().with_min_index(index)
    }

    /// Set the consistency class.
    pub fn with_consistency(mut self, consistency: Consistency) -> ReadOptions {
        self.consistency = Some(consistency);
        self
    }

    /// Set the minimum applied index.
    pub fn with_min_index(mut self, index: u64) -> ReadOptions {
        self.min_index = Some(index);
        self
    }

    /// Whether either parameter is set.
    pub fn is_empty(&self) -> bool {
        self.consistency.is_none() && self.min_index.is_none()
    }

    /// The query pairs these options add to a read, `consistency` first.
    pub fn query_pairs(&self) -> Vec<(&'static str, String)> {
        let mut pairs = Vec::new();
        if let Some(consistency) = self.consistency {
            pairs.push(("consistency", consistency.to_string()));
        }
        if let Some(min_index) = self.min_index {
            pairs.push(("min_index", min_index.to_string()));
        }
        pairs
    }
}

/// A read's answer, together with where in the log the replica that served it
/// had got to.
///
/// Every `/api/v1` read carries the two indexes, so every typed read returns
/// one of these rather than a bare value — including each page a
/// [`pagination`](crate::pagination) pager or the [`LogFollower`] hands back.
/// (`/healthz` is the exception, and the only one: it is outside `/api/v1` and
/// outside consensus, so there is no index to report.) `Deref` and
/// [`into_inner`](Self::into_inner) mean you can mostly ignore the wrapper.
/// The indexes are what make staleness legible:
/// `applied_index` is how far the serving replica has applied, and
/// `committed_index` how far the cluster has committed, so the difference is
/// how far behind this answer is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Versioned<T> {
    /// The decoded body.
    pub value: T,
    /// The serving replica's applied log index, when it reported one.
    pub applied_index: Option<u64>,
    /// The cluster's committed log index as that replica knows it.
    pub committed_index: Option<u64>,
}

impl<T> Versioned<T> {
    /// The body, discarding the indexes.
    pub fn into_inner(self) -> T {
        self.value
    }

    /// How many entries behind the committed frontier this answer is, when
    /// both indexes are known.
    pub fn lag(&self) -> Option<u64> {
        let (applied, committed) = (self.applied_index?, self.committed_index?);
        Some(committed.saturating_sub(applied))
    }

    /// Apply a function to the body, keeping the indexes.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Versioned<U> {
        Versioned {
            value: f(self.value),
            applied_index: self.applied_index,
            committed_index: self.committed_index,
        }
    }
}

impl<T> Deref for Versioned<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

/// Reduce a user-supplied base to the one canonical form.
///
/// Accepts `http://host:7070`, a trailing slash, and a base already ending in
/// `/api/v1` (the form a dev banner prints and people paste), and maps all of
/// them to the same string. The scheme is lowercased because RFC 3986 says
/// schemes are case-insensitive and the TLS decision below compares literally.
///
/// Private: a caller who wants the canonical form of the base they supplied
/// reads it back from [`Client::base_url`], so exposing the function as well
/// would only be a second way to ask the same question.
fn normalize_base_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    let canonical = match trimmed.find("://") {
        Some(scheme_end) => {
            let (scheme, rest) = trimmed.split_at(scheme_end);
            format!("{}{rest}", scheme.to_ascii_lowercase())
        }
        None => trimmed.to_string(),
    };

    canonical
        .strip_suffix("/api/v1")
        .unwrap_or(&canonical)
        .trim_end_matches('/')
        .to_string()
}

/// A `reqwest::ClientBuilder` for a *normalized* base, skipping the platform's
/// native root store when the base is not `https://`.
///
/// Loading native roots enumerates the macOS keychain eagerly — seconds,
/// before any request is made — even for a plain `http://127.0.0.1` base that
/// will never touch TLS. This is the one trick worth keeping: a plain-HTTP
/// base pays nothing, and an `https://` base keeps the platform trust store
/// automatically under the same scheme check.
///
/// With the `rustls-tls-native-roots` feature the builder carries a
/// preconfigured rustls config (ring provider; the Mozilla bundle, plus the
/// platform store for an `https://` base), so reqwest's own TLS builder
/// methods do not apply to it; a program that needs a different trust store
/// builds its own `reqwest::Client` and hands it to
/// [`ClientBuilder::http_client`].
///
/// Exposed because a program that builds its own `reqwest::Client` — a
/// readiness poller, say — wants the same behaviour without reimplementing it.
pub fn plain_http_builder(base: &str) -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    // Compared as bytes, not sliced as `str`: a base whose first eight bytes
    // straddle a multi-byte character must not panic here.
    let is_https = base
        .as_bytes()
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"https://"));
    // Without a TLS backend compiled in there are no roots to load, and every
    // builder is already "plain".
    #[cfg(feature = "rustls-tls-native-roots")]
    let builder = builder.tls_backend_preconfigured(rustls_config(is_https));
    #[cfg(not(feature = "rustls-tls-native-roots"))]
    let _ = is_https;
    builder
}

/// The rustls config behind the default TLS backend: ring provider, the
/// Mozilla bundle, and — when `native_roots` — the platform trust store. An
/// unreadable or partly unparsable platform store degrades to whatever did
/// load, as reqwest's own loader does.
#[cfg(feature = "rustls-tls-native-roots")]
fn rustls_config(native_roots: bool) -> rustls::ClientConfig {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if native_roots {
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    }
    rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("the ring provider supports the default protocol versions")
    .with_root_certificates(roots)
    .with_no_client_auth()
}

/// Everything a [`Client`] shares between its scoped clones.
#[derive(Debug)]
struct Inner {
    base: String,
    http: reqwest::Client,
    credential: Credential,
    rate_limiter: Option<Arc<ClientRateLimiter>>,
}

/// Builds a [`Client`].
///
/// ```no_run
/// use coppice_client::Client;
///
/// let client = Client::builder("https://coppice.example:7070")
///     .token("an-oidc-access-token")
///     .timeout(std::time::Duration::from_secs(10))
///     .build()?;
/// # Ok::<(), coppice_client::Error>(())
/// ```
#[derive(Debug, Clone)]
pub struct ClientBuilder {
    base: String,
    credential: Credential,
    timeout: Duration,
    http: Option<reqwest::Client>,
    rate_limit: Option<Quota>,
}

impl ClientBuilder {
    /// Start from a base URL. Accepts a bare base (`http://host:7070`), a
    /// trailing slash, or one already ending in `/api/v1`.
    pub fn new(base: impl AsRef<str>) -> ClientBuilder {
        ClientBuilder {
            base: normalize_base_url(base.as_ref()),
            credential: Credential::None,
            timeout: DEFAULT_TIMEOUT,
            http: None,
            rate_limit: Some(Quota::per_second(DEFAULT_RATE_LIMIT_RPS)),
        }
    }

    /// Attach `Authorization: Bearer <token>` to every request.
    ///
    /// An empty or whitespace-only token is treated as no token at all: an
    /// environment variable that is set but empty must behave exactly like one
    /// that is unset, and in the open (auth-disabled) posture the header's
    /// mere presence is what must never appear.
    ///
    /// The token is kept as a [`BearerToken`], so neither this builder's
    /// `Debug` nor the built client's can print it.
    ///
    /// This is the convenience for a CLI or any other short-lived tool, whose
    /// process does not outlive its credential. One that does — a service,
    /// a controller, anything long-running — wants
    /// [`token_provider`](Self::token_provider) instead. The two are one
    /// setting: the last call of either wins.
    pub fn token(mut self, token: impl Into<String>) -> ClientBuilder {
        self.credential = match BearerToken::new(token) {
            Some(token) => Credential::Static(token),
            None => Credential::None,
        };
        self
    }

    /// [`token`](Self::token), for a caller holding an `Option` — a `--token`
    /// flag, typically.
    pub fn token_opt(self, token: Option<impl Into<String>>) -> ClientBuilder {
        match token {
            Some(token) => self.token(token),
            None => self,
        }
    }

    /// Ask `provider` for a token immediately before every request, instead
    /// of sending one fixed token.
    ///
    /// This is what a process that outlives its credential needs: the client
    /// calls the provider once per request and caches nothing, so refresh and
    /// rotation happen wherever the provider decides they should. See
    /// [`TokenProvider`] for what that obliges an implementation to do — in
    /// particular, caching and single-flight locking are its business, not
    /// this client's.
    ///
    /// A provider and a static [`token`](Self::token) are one setting, so the
    /// last call of either wins.
    pub fn token_provider(mut self, provider: impl TokenProvider) -> ClientBuilder {
        self.credential = Credential::Provider(Arc::new(provider));
        self
    }

    /// Override the [`DEFAULT_TIMEOUT`] for one request.
    pub fn timeout(mut self, timeout: Duration) -> ClientBuilder {
        self.timeout = timeout;
        self
    }

    /// Override the default request rate limit with `quota`.
    ///
    /// A client sends at most what `quota` allows, measured just before each
    /// request is sent — including [`healthz`](Client::healthz) and
    /// [`auth_config`](Client::auth_config) — and waits for a cell rather
    /// than failing. `Quota::per_second(n)` allows a burst of `n` before
    /// settling to `n` a second; `Quota::with_burst` shapes that. The budget
    /// is shared by every clone of the built client, so pagers and followers
    /// running concurrently draw on one allowance, which is the point. A
    /// [`TokenProvider`] is consulted only after the slot is taken, so its
    /// answer never ages in the limiter's queue.
    ///
    /// The default is [`DEFAULT_RATE_LIMIT_RPS`]; see also
    /// [`no_rate_limit`](Self::no_rate_limit).
    pub fn rate_limit(mut self, quota: Quota) -> ClientBuilder {
        self.rate_limit = Some(quota);
        self
    }

    /// Send requests unthrottled.
    ///
    /// The default limit exists to protect the coordinator from a client
    /// whose polling loops outrun their welcome; turn it off only when a
    /// caller already paces itself. One call of either this or
    /// [`rate_limit`](Self::rate_limit) wins, whichever was last.
    pub fn no_rate_limit(mut self) -> ClientBuilder {
        self.rate_limit = None;
        self
    }

    /// Use a caller-supplied `reqwest::Client` instead of building one.
    ///
    /// The timeout, the TLS posture and the connection pool are then entirely
    /// that client's; nothing here overrides them. Reach for it to share one
    /// connection pool across several Coppice clients, or to set anything a
    /// `reqwest::ClientBuilder` configures and this builder does not — a
    /// proxy, a custom root store, default headers, the redirect policy,
    /// per-request and connect timeouts.
    ///
    /// It is not an interception point: a `reqwest::Client` has no injectable
    /// middleware, so nothing supplied here sees or rewrites the requests this
    /// crate makes.
    ///
    /// One default header is this crate's business: `Authorization`. A
    /// supplied client's default headers ride on every request it sends and
    /// cannot be removed per request, so a default `Authorization` there
    /// defeats the promise that a client with no token — or a
    /// [`TokenProvider`] answering `None` — sends no such header, and hands
    /// that credential to `/healthz` as well. Leave it out of a client
    /// supplied here; credentials belong to [`token`](Self::token) or
    /// [`token_provider`](Self::token_provider).
    pub fn http_client(mut self, http: reqwest::Client) -> ClientBuilder {
        self.http = Some(http);
        self
    }

    /// Build the client.
    pub fn build(self) -> Result<Client> {
        if self.base.is_empty() {
            return Err(Error::InvalidBaseUrl {
                base: self.base,
                reason: "the base URL is empty".to_string(),
            });
        }
        // Parsed here and thrown away: the client formats its URLs as strings,
        // but a base that is not a URL should fail when the client is built,
        // naming the base, rather than on the first request with whatever
        // `reqwest` makes of it.
        reqwest::Url::parse(&format!("{}/api/v1/", self.base)).map_err(|e| {
            Error::InvalidBaseUrl {
                base: self.base.clone(),
                reason: e.to_string(),
            }
        })?;

        let http = match self.http {
            Some(http) => http,
            None => plain_http_builder(&self.base)
                .timeout(self.timeout)
                // The same duration again, as the *connect* bound. Ordinary
                // requests are already covered by the total timeout above, so
                // this changes nothing for them; it exists for the one request
                // that opts out of the total timeout — a job-event
                // subscription, whose response is meant to stay open for hours
                // (see [`Client::subscribe_job_events`]). Without it, that
                // request would have no bound on reaching a host at all.
                .connect_timeout(self.timeout)
                .build()
                .map_err(Error::Build)?,
        };

        Ok(Client {
            inner: Arc::new(Inner {
                base: self.base,
                http,
                credential: self.credential,
                rate_limiter: self
                    .rate_limit
                    .map(|quota| Arc::new(RateLimiter::direct(quota))),
            }),
            read: ReadOptions::new(),
        })
    }
}

/// A client bound to one coordinator's `/api/v1` surface.
///
/// Cloning is cheap — the connection pool, the base URL and the token are
/// shared — so a `Client` is meant to be passed around by value.
#[derive(Debug, Clone)]
pub struct Client {
    inner: Arc<Inner>,
    read: ReadOptions,
}

impl Client {
    /// A [`ClientBuilder`] for `base`.
    pub fn builder(base: impl AsRef<str>) -> ClientBuilder {
        ClientBuilder::new(base)
    }

    /// A client for `base` with no token and the default timeout.
    pub fn new(base: impl AsRef<str>) -> Result<Client> {
        ClientBuilder::new(base).build()
    }

    /// A client for the local coordinator ([`DEFAULT_BASE_URL`]).
    pub fn local() -> Result<Client> {
        Client::new(DEFAULT_BASE_URL)
    }

    /// The normalized base URL, without the `/api/v1` prefix.
    pub fn base_url(&self) -> &str {
        &self.inner.base
    }

    /// Whether this client sends a credential at all.
    ///
    /// True for a static token and true for a [`TokenProvider`], even before
    /// the provider has ever been asked: whether *that* answers with a token
    /// is a per-request question, and asking it here would mean a network
    /// round trip behind a predicate that reads free.
    pub fn has_credential(&self) -> bool {
        self.inner.credential.is_some()
    }

    /// The absolute URL for an `/api/v1`-relative path (see [`paths`]).
    pub fn url(&self, path: &str) -> String {
        format!("{}/api/v1{path}", self.inner.base)
    }

    /// The absolute URL for a path outside `/api/v1` — [`paths::HEALTHZ`].
    pub fn root_url(&self, path: &str) -> String {
        format!("{}{path}", self.inner.base)
    }

    /// The read options this client applies.
    pub fn read_options(&self) -> &ReadOptions {
        &self.read
    }

    /// A clone of this client whose reads carry `options`.
    ///
    /// Scoped rather than mutating: the original keeps its own options, so a
    /// long-lived shared client can hand out a strongly-consistent view for
    /// one call without anything else noticing.
    pub fn with_read_options(&self, options: ReadOptions) -> Client {
        Client {
            inner: Arc::clone(&self.inner),
            read: options,
        }
    }

    // -- the untyped escape hatch -------------------------------------------

    /// GET an `/api/v1`-relative path and return the body as it arrived.
    ///
    /// This is the forward-compatibility hatch, and the one a `--json` mode
    /// wants: it prints the server's own body, including fields this client is
    /// too old to know about, so a machine-readable rendering can never
    /// disagree with the wire. Use [`paths`] to build `path` and a params
    /// struct's `query_pairs()` to build `query`, and the request is exactly
    /// the one the typed method would have made.
    ///
    /// This client's [`ReadOptions`] are applied, like any other read.
    pub async fn get_value(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<Versioned<serde_json::Value>> {
        self.get(path, query).await
    }

    /// POST a JSON body to an `/api/v1`-relative path and return the answer as
    /// it arrived.
    pub async fn post_value(&self, path: &str, body: &impl Serialize) -> Result<serde_json::Value> {
        self.post(path, Some(body)).await
    }

    /// PUT a JSON body to an `/api/v1`-relative path and return the answer as
    /// it arrived.
    pub async fn put_value(&self, path: &str, body: &impl Serialize) -> Result<serde_json::Value> {
        self.put(path, body).await
    }

    // -- session and auth ---------------------------------------------------

    /// `GET /healthz` — is this process serving?
    ///
    /// Outside `/api/v1` and outside authentication: reaching it at all is the
    /// answer. It says nothing about readiness, phase, or cluster health.
    ///
    /// No credential is sent, and a [`TokenProvider`] is not consulted: a
    /// liveness probe that failed because an identity provider was down would
    /// be reporting on the wrong process.
    pub async fn healthz(&self) -> Result<HealthzResponse> {
        let request = self.inner.http.get(self.root_url(paths::HEALTHZ));
        let response = self.send(request).await?;
        Ok(decode(response).await?.0)
    }

    /// `GET /api/v1/session` — who this client's credential proves it is, and
    /// what that identity may do.
    pub async fn session(&self) -> Result<Versioned<GetSessionResponse>> {
        self.get(paths::SESSION, &[]).await
    }

    /// `GET /api/v1/auth/config` — the deployment's public authentication
    /// posture. Reachable without a credential, because a client cannot
    /// obtain one without knowing this.
    ///
    /// Like [`healthz`](Self::healthz), no credential is sent and a
    /// [`TokenProvider`] is not consulted: the point of the call is to learn
    /// how to authenticate, so it must work on a client that has no credential
    /// set up yet — and a provider that cannot answer (its endpoint may be
    /// behind the very auth this call is probing) must not fail it.
    pub async fn auth_config(&self) -> Result<Versioned<GetAuthConfigResponse>> {
        let request = self.inner.http.get(self.url(paths::AUTH_CONFIG));
        let response = self.send(request).await?;
        let (value, indexes) = decode(response).await?;
        Ok(Versioned {
            value,
            applied_index: indexes.applied,
            committed_index: indexes.committed,
        })
    }

    /// `GET /api/v1/authorization` — the replicated role bindings and the
    /// groups-claim name. A **strong** read by default: this is the document
    /// an operator edits and PUTs back, and a read-modify-write over a stale
    /// snapshot silently reverts whatever landed in between.
    pub async fn authorization(&self) -> Result<Versioned<GetAuthorizationResponse>> {
        self.get(paths::AUTHORIZATION, &[]).await
    }

    /// `PUT /api/v1/authorization` — replace the bindings list wholesale.
    ///
    /// Full replacement, not a merge: whatever is in `request` is what the
    /// cluster ends up with. Pair the returned `log_index` with
    /// [`ReadOptions::at_least`] to read your own write back.
    pub async fn update_authorization(
        &self,
        request: &UpdateAuthorizationRequest,
    ) -> Result<UpdateAuthorizationResponse> {
        request
            .validate()
            .map_err(|e| Error::InvalidRequest(e.to_string()))?;
        self.put_json(paths::AUTHORIZATION, request).await
    }

    // -- cluster ------------------------------------------------------------

    /// `GET /api/v1/overview` — queue depth and cluster capacity in one read.
    pub async fn overview(&self) -> Result<Versioned<GetClusterOverviewResponse>> {
        self.get(paths::OVERVIEW, &[]).await
    }

    /// `GET /api/v1/queue/stats` — the queue half of the overview on its own.
    pub async fn queue_stats(&self) -> Result<Versioned<QueueStats>> {
        self.get(paths::QUEUE_STATS, &[]).await
    }

    /// `GET /api/v1/coordinators` — this replica's view of the raft cluster.
    pub async fn coordinators(&self) -> Result<Versioned<GetCoordinatorStatusResponse>> {
        self.get(paths::COORDINATORS, &[]).await
    }

    // -- jobs ---------------------------------------------------------------

    /// `GET /api/v1/jobs` — one page of the filtered job list.
    ///
    /// A short page with a non-null `next_cursor` means *continue*, never
    /// *done*. [`list_jobs_paged`](Self::list_jobs_paged) does the walking.
    ///
    /// A filter is checked with
    /// [`JobFilter::validate`](crate::JobFilter::validate) before anything is
    /// sent, so a malformed tree is an [`Error::InvalidRequest`] rather than a
    /// round trip to be refused.
    pub async fn list_jobs(&self, params: &ListJobsParams) -> Result<Versioned<ListJobsResponse>> {
        if let Some(filter) = &params.filter {
            filter.validate().map_err(Error::InvalidRequest)?;
        }
        self.get(paths::JOBS, &params.query_pairs()).await
    }

    /// A pager over `GET /api/v1/jobs`.
    pub fn list_jobs_paged(&self, params: ListJobsParams) -> JobPager {
        JobPager::new(self.clone(), params)
    }

    /// `POST /api/v1/jobs` — submit up to
    /// [`MAX_JOBS_PER_SUBMISSION`](crate::types::MAX_JOBS_PER_SUBMISSION) jobs
    /// in one round trip.
    ///
    /// **Not atomic**: the cluster judges each job on its own, and the answer
    /// carries one [`JobOutcome`](crate::JobOutcome) per job. A refused job is
    /// an outcome, not an error — an `Ok` does not mean every job was
    /// submitted, so check
    /// [`all_submitted`](SubmitJobsResponse::all_submitted), look at
    /// [`refused`](SubmitJobsResponse::refused), or use
    /// [`ensure_all_submitted`](SubmitJobsResponse::ensure_all_submitted).
    /// `Err` is for problems with the request as a whole (malformed, too big,
    /// not the leader, unavailable).
    ///
    /// Each job's id is its own idempotency identity: resending the identical
    /// request after a timeout, a connection loss, a leader change, or an
    /// `unknown` outcome is always safe — jobs that already committed come back
    /// `already_submitted`. Mint a fresh [`JobId`] per logical job, and reuse
    /// it verbatim on every retry.
    ///
    /// For more jobs than one submission may carry, see
    /// [`submit_jobs_in_chunks`](Self::submit_jobs_in_chunks).
    pub async fn submit_jobs(&self, request: &SubmitJobsRequest) -> Result<SubmitJobsResponse> {
        request.validate().map_err(Error::InvalidRequest)?;
        let body = serde_json::to_vec(request)
            .map_err(|e| Error::InvalidRequest(format!("encoding the submission: {e}")))?;
        if body.len() > MAX_SUBMISSION_BODY {
            return Err(Error::InvalidRequest(format!(
                "the submission encodes to {} bytes, more than the {MAX_SUBMISSION_BODY} one \
                 request may carry; split it (see `submit_jobs_in_chunks`)",
                body.len()
            )));
        }
        self.post_json(paths::JOBS, request).await
    }

    /// `POST /api/v1/jobs` — submit one job: a submission of one.
    pub async fn submit_job(&self, job: &JobSubmission) -> Result<SubmitJobsResponse> {
        self.submit_jobs(&SubmitJobsRequest::new([job.clone()]))
            .await
    }

    /// Submit any number of jobs as consecutive submissions, each within the
    /// server's job-count and body-size limits (see [`submission_chunks`]).
    ///
    /// **Per-job outcomes, not atomic.** Each chunk is a non-atomic
    /// submission, so a refused job shows up as an outcome in that chunk's
    /// response, not as an error; the returned responses are in chunk order.
    /// An `Err` means a chunk failed as a whole (a whole-request error):
    /// [`ChunkedSubmitError::committed`] holds the responses of the chunks
    /// that were answered and [`ChunkedSubmitError::failed`] the job indexes
    /// of the chunk that was not. Resending everything is safe, since each
    /// job's id is its idempotency identity.
    pub async fn submit_jobs_in_chunks(
        &self,
        jobs: &[JobSubmission],
    ) -> std::result::Result<Vec<SubmitJobsResponse>, ChunkedSubmitError> {
        let chunks = submission_chunks(jobs).map_err(|error| ChunkedSubmitError {
            committed: Vec::new(),
            failed: 0..jobs.len(),
            error,
        })?;
        let mut committed = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let request = SubmitJobsRequest::new(jobs[chunk.clone()].iter().cloned());
            match self.submit_jobs(&request).await {
                Ok(response) => committed.push(response),
                Err(error) => {
                    return Err(ChunkedSubmitError {
                        committed,
                        failed: chunk,
                        error,
                    })
                }
            }
        }
        Ok(committed)
    }

    /// `GET /api/v1/jobs/{job}` — one job in full.
    pub async fn job(&self, job: JobId) -> Result<Versioned<JobDetail>> {
        self.get(&paths::job(job), &[]).await
    }

    /// `POST /api/v1/jobs/query` — read up to
    /// [`MAX_JOBS_PER_QUERY`](crate::types::MAX_JOBS_PER_QUERY) jobs in one
    /// round trip, each with its summary row and attempts, or `not_found`.
    ///
    /// A read: this client's [`ReadOptions`] are applied, and the answer is
    /// [`Versioned`] like any other read. For more ids than one read may name,
    /// see [`query_jobs_in_chunks`](Self::query_jobs_in_chunks).
    pub async fn query_jobs(&self, jobs: &[JobId]) -> Result<Versioned<QueryJobsResponse>> {
        let request = QueryJobsRequest::new(jobs.iter().copied());
        request.validate().map_err(Error::InvalidRequest)?;
        self.post_read(paths::JOBS_QUERY, &request).await
    }

    /// Read any number of jobs as consecutive reads of at most
    /// [`MAX_JOBS_PER_QUERY`](crate::types::MAX_JOBS_PER_QUERY) ids each,
    /// returning the answers in order. An empty slice makes no request.
    ///
    /// An answer that stopped at the server's response byte budget lists the
    /// rest as `omitted`; those ids are asked for again in the next read, so
    /// together the answers' `jobs` cover every requested id exactly once, in
    /// request order, and every returned answer's `omitted` is empty.
    ///
    /// Each read is its own, so different answers may come from different
    /// views; pin them with [`ReadOptions::at_least`] if that matters. Reads
    /// change nothing, so an `Err` is safe to retry whole.
    pub async fn query_jobs_in_chunks(
        &self,
        jobs: &[JobId],
    ) -> Result<Vec<Versioned<QueryJobsResponse>>> {
        let mut answers = Vec::with_capacity(jobs.len().div_ceil(MAX_JOBS_PER_QUERY));
        let mut next = 0;
        while next < jobs.len() {
            let chunk = &jobs[next..jobs.len().min(next + MAX_JOBS_PER_QUERY)];
            let mut answer = self.query_jobs(chunk).await?;
            let answered = answer.value.jobs.len();
            // The server always answers at least one id; anything else would
            // loop forever, so it is reported rather than retried.
            if answered == 0 || answered + answer.value.omitted.len() != chunk.len() {
                return Err(Error::InvalidResponse(format!(
                    "a read of {} ids answered {answered} and omitted {}",
                    chunk.len(),
                    answer.value.omitted.len()
                )));
            }
            answer.value.omitted.clear();
            answers.push(answer);
            next += answered;
        }
        Ok(answers)
    }

    /// `POST /api/v1/jobs/abort` — abort up to
    /// [`MAX_JOBS_PER_ABORT`](crate::types::MAX_JOBS_PER_ABORT) jobs in one
    /// round trip.
    ///
    /// **Not atomic**: the answer carries one
    /// [`AbortOutcome`](crate::AbortOutcome) per job — `accepted`,
    /// `already_terminal`, `not_found`, `refused` or `unknown` — so an `Ok`
    /// does not mean every job was aborted. `Err` is for problems with the
    /// request as a whole. A repeated abort changes nothing, so resending the
    /// identical request after any failure or `unknown` outcome is safe.
    pub async fn abort_jobs(&self, request: &AbortJobsRequest) -> Result<AbortJobsResponse> {
        request.validate().map_err(Error::InvalidRequest)?;
        let body = serde_json::to_vec(request)
            .map_err(|e| Error::InvalidRequest(format!("encoding the abort: {e}")))?;
        if body.len() > MAX_ABORT_BODY {
            return Err(Error::InvalidRequest(format!(
                "the abort encodes to {} bytes, more than the {MAX_ABORT_BODY} one request may \
                 carry; split it (see `abort_jobs_in_chunks`)",
                body.len()
            )));
        }
        self.post_json(paths::JOBS_ABORT, request).await
    }

    /// Abort any number of jobs as consecutive aborts, each within the
    /// server's job-count and body-size limits (see [`abort_chunks`]).
    ///
    /// Each chunk is a non-atomic abort, so a refused job is an outcome in
    /// that chunk's response. An `Err` means a chunk failed as a whole:
    /// [`ChunkedAbortError::committed`] holds the answered chunks and
    /// [`ChunkedAbortError::failed`] the job indexes of the one that was not.
    pub async fn abort_jobs_in_chunks(
        &self,
        jobs: &[JobAbortRequest],
    ) -> std::result::Result<Vec<AbortJobsResponse>, ChunkedAbortError> {
        let chunks = abort_chunks(jobs).map_err(|error| ChunkedAbortError {
            committed: Vec::new(),
            failed: 0..jobs.len(),
            error,
        })?;
        let mut committed = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let request = AbortJobsRequest::new(jobs[chunk.clone()].iter().cloned());
            match self.abort_jobs(&request).await {
                Ok(response) => committed.push(response),
                Err(error) => {
                    return Err(ChunkedAbortError {
                        committed,
                        failed: chunk,
                        error,
                    })
                }
            }
        }
        Ok(committed)
    }

    /// `POST /api/v1/jobs/{job}/abort` — ask for one job to stop.
    ///
    /// This commits a desired-state transition; it does not synchronously stop
    /// the container. An unknown job is an [`Error::Api`] with
    /// [`ErrorCode::NotFound`](crate::ErrorCode::NotFound) (404); a job that
    /// has already ended is [`ErrorCode::Rejected`](crate::ErrorCode::Rejected)
    /// (409). For many jobs, see [`abort_jobs`](Self::abort_jobs).
    pub async fn abort_job(
        &self,
        job: JobId,
        request: &AbortJobRequest,
    ) -> Result<AbortJobResponse> {
        self.post_json(&paths::job_abort(job), request).await
    }

    /// `PUT /api/v1/jobs/{job}/metadata` — replace the whole metadata map.
    ///
    /// Sending an empty map clears it, which is the point of the verb. For a
    /// caller that owns only some keys,
    /// [`update_job_metadata`](Self::update_job_metadata) is the patch.
    pub async fn replace_job_metadata(
        &self,
        job: JobId,
        request: &ReplaceJobMetadataRequest,
    ) -> Result<ReplaceJobMetadataResponse> {
        request
            .metadata
            .validate()
            .map_err(|e| Error::InvalidRequest(e.to_string()))?;
        self.put_json(&paths::job_metadata(job), request).await
    }

    /// `POST /api/v1/jobs/{job}/metadata` — merge `set` over the stored map,
    /// then remove the `unset` keys.
    pub async fn update_job_metadata(
        &self,
        job: JobId,
        request: &UpdateJobMetadataRequest,
    ) -> Result<UpdateJobMetadataResponse> {
        request
            .validate()
            .map_err(|e| Error::InvalidRequest(e.to_string()))?;
        self.post_json(&paths::job_metadata(job), request).await
    }

    /// `GET /api/v1/jobs/{job}/timeline` — one page of a job's transitions.
    pub async fn job_timeline(
        &self,
        job: JobId,
        params: &TimelineParams,
    ) -> Result<Versioned<GetJobTimelineResponse>> {
        self.get(&paths::job_timeline(job), &params.query_pairs())
            .await
    }

    /// A pager over `GET /api/v1/jobs/{job}/timeline`.
    pub fn job_timeline_paged(&self, job: JobId, params: TimelineParams) -> TimelinePager {
        TimelinePager::new(self.clone(), job, params)
    }

    /// `GET /api/v1/jobs/{job}/logs` — one page of a job's captured output.
    ///
    /// The parameters are checked with
    /// [`LogsParams::validate`](crate::LogsParams::validate) before anything
    /// is sent — which is also what covers
    /// [`job_logs_paged`](Self::job_logs_paged) and
    /// [`follow_job_logs`](Self::follow_job_logs), since both reach the wire
    /// through here.
    pub async fn job_logs(
        &self,
        job: JobId,
        params: &LogsParams,
    ) -> Result<Versioned<GetJobLogsResponse>> {
        params.validate().map_err(Error::InvalidRequest)?;
        self.get(&paths::job_logs(job), &params.query_pairs()).await
    }

    /// A pager over `GET /api/v1/jobs/{job}/logs`, stopping at the head.
    pub fn job_logs_paged(&self, job: JobId, params: LogsParams) -> LogPager {
        LogPager::new(self.clone(), job, params)
    }

    /// A follower over `GET /api/v1/jobs/{job}/logs` that keeps going as new
    /// output arrives, until the job is finished. See [`LogFollower`].
    pub fn follow_job_logs(&self, job: JobId, options: FollowOptions) -> LogFollower {
        LogFollower::new(self.clone(), job, options)
    }

    /// `GET /api/v1/jobs/{job}/usage` — one page of a job's resource samples.
    pub async fn job_usage(
        &self,
        job: JobId,
        params: &UsageParams,
    ) -> Result<Versioned<GetJobUsageResponse>> {
        self.get(&paths::job_usage(job), &params.query_pairs())
            .await
    }

    /// A pager over `GET /api/v1/jobs/{job}/usage`.
    pub fn job_usage_paged(&self, job: JobId, params: UsageParams) -> UsagePager {
        UsagePager::new(self.clone(), job, params)
    }

    // -- job events ---------------------------------------------------------

    /// `GET /api/v1/events` — one subscription to the filtered job-event
    /// stream.
    ///
    /// `filter` selects an **open set**: every job matching it, including jobs
    /// submitted after the subscription opened. It is checked with
    /// [`JobFilter::validate_subscribable`](crate::JobFilter::validate_subscribable)
    /// before anything is sent, so a leaf a subscription cannot answer —
    /// `phase`, `node`, `image`, `search`, `submitted`, `requests` — is an
    /// [`Error::InvalidRequest`] naming it rather than a round trip to be
    /// refused.
    ///
    /// `cursor` resumes from just after that applied index; `None` starts from
    /// wherever the replica is now. It is sent as `Last-Event-ID`, which is
    /// what the server honours first.
    ///
    /// The returned stream is **one connection**, and the server ends it when
    /// the credential expires or the replica drains. For a subscription that
    /// outlives its connections, use
    /// [`watch_job_events`](Self::watch_job_events); for the full
    /// list-then-subscribe loop, [`watch_jobs`](Self::watch_jobs).
    ///
    /// Opening the stream is an ordinary request: it waits for the rate-limit
    /// slot and carries the credential like any other. What it does not carry
    /// is this client's request timeout — a response meant to stay open for
    /// hours cannot be abandoned after thirty seconds — so only the connect
    /// timeout bounds it. See [`STREAM_TIMEOUT`].
    ///
    /// Quiet is fine: the server bookmarks progress at least every 15 s, and
    /// that bookmark doubles as the stream's keepalive. Silence beyond
    /// [`crate::DEFAULT_STREAM_IDLE_TIMEOUT`] is treated as a dead connection
    /// instead — [`JobEventStream::next_item`] fails with
    /// [`Error::StreamIdle`], and [`JobEventWatcher`] reconnects from the
    /// cursor exactly as it would after any other retryable failure.
    pub async fn subscribe_job_events(
        &self,
        filter: &JobFilter,
        cursor: Option<u64>,
    ) -> Result<JobEventStream> {
        filter
            .validate_subscribable()
            .map_err(Error::InvalidRequest)?;
        let jobs = serde_json::to_string(filter).expect("a JobFilter always serializes");
        let mut request = self
            .inner
            .http
            .get(self.url(paths::EVENTS))
            .query(&[("jobs", jobs)])
            // `reqwest` has no per-request "no timeout": a request-level `None`
            // falls back to the client's. So the exemption is spelled as a
            // deadline no subscription will reach.
            .timeout(STREAM_TIMEOUT);
        if let Some(cursor) = cursor {
            request = request.header(LAST_EVENT_ID_HEADER, cursor.to_string());
        }

        let response = self.send_authed(request).await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let leader = response
                .headers()
                .get(LEADER_HEADER)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            let body = response.text().await.map_err(Error::Transport)?;
            return Err(api_error(status, &body, leader));
        }
        Ok(JobEventStream::new(response, cursor))
    }

    /// A subscription that reopens itself: the same stream, carried across the
    /// connection endings that are routine. See [`JobEventWatcher`].
    pub fn watch_job_events(&self, filter: JobFilter, options: WatchOptions) -> JobEventWatcher {
        JobEventWatcher::new(self.clone(), filter, options)
    }

    /// The list-then-subscribe loop: list with `filter`, subscribe from that
    /// read's applied index, and on a `gap` do both again. See [`JobWatcher`],
    /// which documents the guarantee in full.
    ///
    /// The snapshot arrives one page per
    /// [`next_item`](crate::JobWatcher::next_item) — a
    /// [`JobWatchItem::SnapshotPage`](crate::JobWatchItem::SnapshotPage) with
    /// its own applied index, `first` on the first and `last` on the last —
    /// and by default lists only the jobs that are **not yet terminal**
    /// ([`SnapshotScope::Live`](crate::SnapshotScope::Live)); the
    /// subscription's filter is `filter` unchanged. A job you track that is
    /// absent from the snapshot has left the live set, and reading it is the
    /// caller's move.
    ///
    /// `options.cursor` is ignored — the first cursor comes from the first
    /// page, which is the only index the snapshot and the stream can agree on.
    pub fn watch_jobs(&self, filter: JobFilter, options: WatchOptions) -> JobWatcher {
        JobWatcher::new(self.clone(), filter, options)
    }

    // -- nodes --------------------------------------------------------------

    /// `GET /api/v1/nodes` — every registered compute node.
    pub async fn list_nodes(&self) -> Result<Versioned<ListNodesResponse>> {
        self.get(paths::NODES, &[]).await
    }

    /// `GET /api/v1/nodes/{node}` — one node in full.
    pub async fn node(&self, node: NodeId) -> Result<Versioned<GetNodeResponse>> {
        self.get(&paths::node(node), &[]).await
    }

    /// `GET /api/v1/nodes/{node}/utilization` — one node's allocated-vs-used
    /// history.
    pub async fn node_utilization(
        &self,
        node: NodeId,
    ) -> Result<Versioned<GetNodeUtilizationResponse>> {
        self.get(&paths::node_utilization(node), &[]).await
    }

    /// `POST /api/v1/nodes/{node}/drain` — drain a node. Only bounded
    /// backfill is admitted from then on; running work continues.
    ///
    /// With a `deadline` the drain is a deadline drain: running
    /// work is given notice and stopped so the node is empty by then. `None`
    /// sends no body, a regular drain.
    pub async fn drain_node(
        &self,
        node: NodeId,
        deadline: Option<Timestamp>,
    ) -> Result<DrainNodeResponse> {
        let path = paths::node_drain(node);
        match deadline {
            Some(deadline) => {
                self.post_json(&path, &serde_json::json!({ "deadline": deadline }))
                    .await
            }
            None => self.post_empty(&path).await,
        }
    }

    /// `POST /api/v1/nodes/{node}/undrain` — clear the operator's drain.
    pub async fn undrain_node(&self, node: NodeId) -> Result<DrainNodeResponse> {
        self.post_empty(&paths::node_undrain(node)).await
    }

    /// `POST /api/v1/nodes/{node}/remove` — evict a node's record. Refused
    /// while the node is not draining or holds a live allocation.
    pub async fn remove_node(&self, node: NodeId) -> Result<RemoveNodeResponse> {
        self.post_empty(&paths::node_remove(node)).await
    }

    // -- quota entities -----------------------------------------------------

    /// `GET /api/v1/quota-entities` — the whole quota tree.
    pub async fn list_quota_entities(&self) -> Result<Versioned<ListQuotaEntitiesResponse>> {
        self.get(paths::QUOTA_ENTITIES, &[]).await
    }

    /// `GET /api/v1/quota-entities/{entity}` — one entity, its ancestry, its
    /// children and its subtree stats. A **strong** read by default.
    ///
    /// `entity` is a ref: an id or a path. A path is percent-encoded as a
    /// single path segment (`/` becomes `%2F`) — see [`paths::quota_entity`].
    pub async fn quota_entity(
        &self,
        entity: impl Into<QuotaEntityRef>,
    ) -> Result<Versioned<GetQuotaEntityResponse>> {
        self.get(&paths::quota_entity(entity.into()), &[]).await
    }

    /// `POST /api/v1/quota-entities` — create or update an entity.
    ///
    /// An upsert keyed on the client-minted id, so a retry after an unknown
    /// outcome lands on the same entity rather than creating a second one.
    pub async fn configure_quota_entity(
        &self,
        request: &ConfigureQuotaEntityRequest,
    ) -> Result<ConfigureQuotaEntityResponse> {
        self.post_json(paths::QUOTA_ENTITIES, request).await
    }

    // -- plumbing -----------------------------------------------------------

    /// Take the rate-limit slot, waiting for a cell when the budget is
    /// spent.
    async fn throttle(&self) {
        if let Some(limiter) = &self.inner.rate_limiter {
            limiter.until_ready().await;
        }
    }

    /// Send a request, waiting for the rate-limit slot first. The path for
    /// everything with no credential — [`healthz`](Self::healthz) and
    /// [`auth_config`](Self::auth_config).
    async fn send(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        self.throttle().await;
        request.send().await.map_err(Error::Transport)
    }

    /// The authed counterpart to [`send`](Self::send), and the path every
    /// authenticated `/api/v1` request takes.
    ///
    /// The order is deliberate: the rate-limit slot is taken *before* the
    /// credential is resolved, so a [`TokenProvider`]'s freshly minted token
    /// never sits in the limiter's queue — potentially long under contention
    /// or a low quota — long enough to expire. The provider's answer is
    /// attached and the request hits the wire immediately after.
    async fn send_authed(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        self.throttle().await;
        let request = self.authed(request).await?;
        request.send().await.map_err(Error::Transport)
    }

    /// Attach the bearer token, when there is one. When there is not, no
    /// `Authorization` header is sent at all — the header's mere presence is
    /// what an open-mode cluster must never see.
    ///
    /// Async because the token may come from a [`TokenProvider`], which is
    /// asked here — once per request, immediately before it is sent, on every
    /// authenticated `/api/v1` path. (`/healthz` is outside authentication
    /// and never comes through here, and `/auth/config` builds its own
    /// request for the same reason: both must work with no credential at
    /// all.)
    ///
    /// The header value is built here rather than through
    /// `RequestBuilder::bearer_auth` for one reason: so it can be marked
    /// sensitive, which is what makes `reqwest`/`hyper` redact it in their own
    /// `Debug` renderings of the request. The same construction is why this is
    /// fallible — a token carrying a byte no header value may hold is a
    /// refusal naming the problem, not a panic inside the HTTP stack.
    async fn authed(&self, request: reqwest::RequestBuilder) -> Result<reqwest::RequestBuilder> {
        let Some(token) = self.inner.credential.resolve().await? else {
            return Ok(request);
        };
        let mut value = reqwest::header::HeaderValue::from_str(&format!(
            "Bearer {}",
            token.expose()
        ))
        .map_err(|_| {
            // The token itself never reaches the message.
            Error::InvalidRequest("the bearer token is not a valid HTTP header value".to_string())
        })?;
        value.set_sensitive(true);
        Ok(request.header(reqwest::header::AUTHORIZATION, value))
    }

    /// The shared GET half: endpoint query pairs first, then this client's
    /// read options.
    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<Versioned<T>> {
        let request = self
            .inner
            .http
            .get(self.url(path))
            .query(query)
            .query(&self.read.query_pairs());
        let response = self.send_authed(request).await?;
        let (value, indexes) = decode(response).await?;
        Ok(Versioned {
            value,
            applied_index: indexes.applied,
            committed_index: indexes.committed,
        })
    }

    async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: Option<&impl Serialize>,
    ) -> Result<T> {
        let request = self.inner.http.post(self.url(path));
        let request = match body {
            Some(body) => request.json(body),
            None => request,
        };
        let response = self.send_authed(request).await?;
        Ok(decode(response).await?.0)
    }

    /// A read carried in a `POST` body (`POST /api/v1/jobs/query`): this
    /// client's read options ride the query string, as on every GET.
    async fn post_read<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &impl Serialize,
    ) -> Result<Versioned<T>> {
        let request = self
            .inner
            .http
            .post(self.url(path))
            .query(&self.read.query_pairs())
            .json(body);
        let response = self.send_authed(request).await?;
        let (value, indexes) = decode(response).await?;
        Ok(Versioned {
            value,
            applied_index: indexes.applied,
            committed_index: indexes.committed,
        })
    }

    async fn post_json<T: DeserializeOwned>(&self, path: &str, body: &impl Serialize) -> Result<T> {
        self.post(path, Some(body)).await
    }

    /// The three node-admin writes take no body at all: the path names the
    /// node and the route names the intent.
    async fn post_empty<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.post(path, None::<&()>).await
    }

    async fn put<T: DeserializeOwned>(&self, path: &str, body: &impl Serialize) -> Result<T> {
        let request = self.inner.http.put(self.url(path)).json(body);
        let response = self.send_authed(request).await?;
        Ok(decode(response).await?.0)
    }

    async fn put_json<T: DeserializeOwned>(&self, path: &str, body: &impl Serialize) -> Result<T> {
        self.put(path, body).await
    }
}

/// The two read indexes a response reports, when it reports them.
#[derive(Debug, Default, Clone, Copy)]
struct ReadIndexes {
    applied: Option<u64>,
    committed: Option<u64>,
}

/// Turn a response into a decoded body, or into the right kind of [`Error`].
///
/// The body is read as text and decoded here rather than through
/// `Response::json`, so a decode failure is distinguishable from a transport
/// one and a non-JSON error body survives into the message.
async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<(T, ReadIndexes)> {
    let status = response.status().as_u16();
    let headers = response.headers();
    let header_u64 = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
    };
    let indexes = ReadIndexes {
        applied: header_u64(APPLIED_INDEX_HEADER),
        committed: header_u64(COMMITTED_INDEX_HEADER),
    };
    let leader = headers
        .get(LEADER_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);

    let success = response.status().is_success();
    let body = response.text().await.map_err(Error::Transport)?;

    if !success {
        return Err(api_error(status, &body, leader));
    }
    let value = serde_json::from_str(&body).map_err(Error::Decode)?;
    Ok((value, indexes))
}

/// Read a non-2xx response into the error it describes.
fn api_error(status: u16, body: &str, leader: Option<String>) -> Error {
    #[derive(Deserialize)]
    struct ErrorBody {
        code: String,
        message: String,
    }

    match serde_json::from_str::<ErrorBody>(body) {
        Ok(parsed) => Error::Api {
            status,
            code: parsed
                .code
                .parse()
                .expect("ErrorCode::from_str never fails"),
            message: parsed.message,
            leader,
        },
        Err(_) => Error::UnexpectedStatus {
            status,
            body: body.trim().to_string(),
            leader,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A malformed filter is refused before any request is made: the base
    /// here is unroutable, so reaching the network would be a transport
    /// error instead. The pager goes through the same call.
    #[tokio::test]
    async fn list_jobs_validates_its_filter_locally() {
        let client = Client::new("http://127.0.0.1:1").unwrap();
        let params = ListJobsParams::new().with_filter(crate::JobFilter::all([]));
        let err = client.list_jobs(&params).await.expect_err("empty `all`");
        assert!(matches!(err, Error::InvalidRequest(_)), "{err:?}");
        let err = client
            .list_jobs_paged(params)
            .next_page()
            .await
            .expect_err("empty `all`");
        assert!(matches!(err, Error::InvalidRequest(_)), "{err:?}");
    }

    /// The `stream=` filter is refused the same way, and the pager and the
    /// follower inherit it by going through `job_logs`. The base here is
    /// unroutable, so reaching the network would be a transport error
    /// instead.
    #[tokio::test]
    async fn job_logs_refuses_an_unknown_stream_locally() {
        let client = Client::new("http://127.0.0.1:1").unwrap();
        let job = JobId::new();
        let params =
            LogsParams::new().with_stream(crate::LogStreamName::Unknown("audit".to_string()));

        let err = client
            .job_logs(job, &params)
            .await
            .expect_err("an unknown stream");
        assert!(matches!(err, Error::InvalidRequest(_)), "{err:?}");

        let err = client
            .job_logs_paged(job, params.clone())
            .next_page()
            .await
            .expect_err("an unknown stream");
        assert!(matches!(err, Error::InvalidRequest(_)), "{err:?}");

        let options =
            FollowOptions::new().with_stream(crate::LogStreamName::Unknown("audit".to_string()));
        let err = client
            .follow_job_logs(job, options)
            .next_page()
            .await
            .expect_err("an unknown stream");
        assert!(matches!(err, Error::InvalidRequest(_)), "{err:?}");
    }

    #[test]
    fn every_accepted_base_normalizes_to_one_form() {
        let want = "http://h:7070";
        for raw in [
            "http://h:7070",
            "http://h:7070/",
            "http://h:7070/api/v1",
            "http://h:7070/api/v1/",
            "  http://h:7070/api/v1/  ",
        ] {
            assert_eq!(normalize_base_url(raw), want, "{raw}");
        }
    }

    /// RFC 3986 says schemes are case-insensitive, and the TLS decision below
    /// compares the scheme literally.
    #[test]
    fn scheme_normalization_is_case_insensitive() {
        assert_eq!(normalize_base_url("HTTPS://h:7070"), "https://h:7070");
        assert_eq!(normalize_base_url("HtTp://h:7070"), "http://h:7070");
    }

    #[test]
    fn url_joins_the_api_prefix() {
        let client = Client::new("http://h:7070/api/v1/").unwrap();
        assert_eq!(client.url("/jobs"), "http://h:7070/api/v1/jobs");
        assert_eq!(client.root_url("/healthz"), "http://h:7070/healthz");
    }

    /// A base whose first eight *bytes* straddle a multi-byte character must
    /// not panic the scheme check.
    #[test]
    fn a_non_ascii_scheme_does_not_panic() {
        for base in ["a\u{e9}\u{e9}\u{e9}\u{e9}://host", "\u{e9}", "short"] {
            let _ = plain_http_builder(base);
            let _ = Client::new(base);
        }
    }

    #[test]
    fn clients_build_for_http_and_https_bases() {
        assert!(Client::new("http://h:7070").is_ok());
        assert!(Client::new("https://h:7070").is_ok());
        assert!(Client::new("HTTPS://h:7070").is_ok());
    }

    #[test]
    fn an_unparseable_base_is_a_typed_error() {
        let err = Client::new("not a url at all").expect_err("no scheme, no host");
        assert!(matches!(err, Error::InvalidBaseUrl { .. }), "{err:?}");
        assert!(Client::new("").is_err());
    }

    /// The default base and the default port are two literals that must name
    /// the same endpoint, and the base must survive its own normalization.
    #[test]
    fn the_default_base_names_the_default_port() {
        assert_eq!(DEFAULT_BASE_URL, format!("http://127.0.0.1:{DEFAULT_PORT}"));
        assert_eq!(normalize_base_url(DEFAULT_BASE_URL), DEFAULT_BASE_URL);
    }

    #[test]
    fn an_empty_token_is_no_token() {
        assert!(!Client::builder("http://h:7070")
            .token("   ")
            .build()
            .unwrap()
            .has_credential());
        assert!(!Client::builder("http://h:7070")
            .token_opt(None::<String>)
            .build()
            .unwrap()
            .has_credential());
        assert!(Client::builder("http://h:7070")
            .token("t")
            .build()
            .unwrap()
            .has_credential());
    }

    /// A provider and a static token are one setting, so whichever was set
    /// last is the posture the client ends up with.
    #[test]
    fn a_provider_and_a_static_token_replace_one_another() {
        struct Never;
        impl crate::TokenProvider for Never {
            fn token(
                &self,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = std::result::Result<Option<BearerToken>, crate::BoxError>,
                        > + Send
                        + '_,
                >,
            > {
                Box::pin(async { Ok(None) })
            }
        }

        let provider_last = Client::builder("http://h:7070")
            .token("t")
            .token_provider(Never)
            .build()
            .unwrap();
        assert!(matches!(
            provider_last.inner.credential,
            Credential::Provider(_)
        ));

        let token_last = Client::builder("http://h:7070")
            .token_provider(Never)
            .token("t")
            .build()
            .unwrap();
        assert!(matches!(token_last.inner.credential, Credential::Static(_)));

        // An empty token clears a provider too: it is the same setting.
        let cleared = Client::builder("http://h:7070")
            .token_provider(Never)
            .token("  ")
            .build()
            .unwrap();
        assert!(!cleared.has_credential());
    }

    /// `Client` and `ClientBuilder` are both `Debug`, and both get printed —
    /// into `tracing`, into a test failure, into an enclosing struct's own
    /// derive. Neither may carry the credential out with it.
    #[test]
    fn debug_of_a_client_or_its_builder_never_prints_the_token() {
        let builder = Client::builder("http://h:7070").token("s3cr3t");
        let rendered = format!("{builder:?}");
        assert!(!rendered.contains("s3cr3t"), "{rendered}");

        let client = builder.build().unwrap();
        let rendered = format!("{client:?}");
        assert!(!rendered.contains("s3cr3t"), "{rendered}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
    }

    /// A token carrying a byte no header value may hold is a typed refusal
    /// naming the problem — not a panic inside the HTTP stack — and the
    /// message does not quote the token back.
    #[tokio::test]
    async fn a_token_that_cannot_be_a_header_value_is_refused() {
        let client = Client::builder("http://h:7070")
            .token("a\nb")
            .build()
            .unwrap();
        let err = client
            .authed(client.inner.http.get(client.url("/session")))
            .await
            .expect_err("a control character cannot ride in a header");
        assert!(matches!(err, Error::InvalidRequest(_)), "{err:?}");
        assert!(!err.to_string().contains("a\nb"));
    }

    #[test]
    fn read_options_render_their_query_pairs() {
        assert!(ReadOptions::new().query_pairs().is_empty());
        assert_eq!(
            ReadOptions::strong().with_min_index(42).query_pairs(),
            vec![
                ("consistency", "strong".to_string()),
                ("min_index", "42".to_string())
            ]
        );
        assert_eq!(
            ReadOptions::at_least(7).query_pairs(),
            vec![("min_index", "7".to_string())]
        );
    }

    /// Scoping must not disturb the client it came from.
    #[test]
    fn with_read_options_returns_a_scoped_clone() {
        let client = Client::new("http://h:7070").unwrap();
        let strong = client.with_read_options(ReadOptions::strong());
        assert_eq!(strong.read_options().consistency, Some(Consistency::Strong));
        assert_eq!(client.read_options().consistency, None);
        assert_eq!(strong.base_url(), client.base_url());
    }

    /// The default limit is on, [`rate_limit`](ClientBuilder::rate_limit)
    /// replaces it, and [`no_rate_limit`](ClientBuilder::no_rate_limit)
    /// removes it — whichever call came last wins.
    #[test]
    fn the_rate_limit_setting_keeps_its_last_call() {
        let default = Client::new("http://h:7070").unwrap();
        assert!(default.inner.rate_limiter.is_some());

        let raised = Client::builder("http://h:7070")
            .rate_limit(Quota::per_second(NonZeroU32::new(100).unwrap()))
            .build()
            .unwrap();
        assert!(raised.inner.rate_limiter.is_some());

        let off = Client::builder("http://h:7070")
            .no_rate_limit()
            .build()
            .unwrap();
        assert!(off.inner.rate_limiter.is_none());

        // And the last call wins, in either order.
        assert!(Client::builder("http://h:7070")
            .no_rate_limit()
            .rate_limit(Quota::per_second(DEFAULT_RATE_LIMIT_RPS))
            .build()
            .unwrap()
            .inner
            .rate_limiter
            .is_some());
        assert!(Client::builder("http://h:7070")
            .rate_limit(Quota::per_second(DEFAULT_RATE_LIMIT_RPS))
            .no_rate_limit()
            .build()
            .unwrap()
            .inner
            .rate_limiter
            .is_none());
    }

    /// The limiter actually throttles: with a burst of one and a rate of one
    /// a second, a second request waits for its cell. The bounds are loose —
    /// this asserts pacing, not a millisecond-accurate clock.
    #[tokio::test]
    async fn the_limiter_spaces_requests_out() {
        use std::time::Instant;

        use crate::HealthStatus;

        let app = axum::Router::new().route(
            "/healthz",
            axum::routing::get(|| async {
                axum::Json(HealthzResponse {
                    status: HealthStatus::Ok,
                })
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = Client::builder(format!("http://{addr}"))
            .rate_limit(Quota::per_second(NonZeroU32::new(1).unwrap()))
            .build()
            .unwrap();

        let start = Instant::now();
        client.healthz().await.expect("first is free");
        client.healthz().await.expect("second waits a second");
        let elapsed = start.elapsed();
        // The first request is free and the second pays a full interval.
        assert!(elapsed >= Duration::from_millis(900), "{elapsed:?}");
        // …but nowhere near the thirty-second default timeout.
        assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    }

    #[test]
    fn an_error_body_becomes_a_typed_api_error() {
        let err = api_error(404, r#"{"code":"NOT_FOUND","message":"no such job"}"#, None);
        assert!(err.is_not_found());
        assert_eq!(err.status(), Some(404));
        assert_eq!(err.to_string(), "api error (NOT_FOUND): no such job");
    }

    #[test]
    fn a_non_json_error_body_keeps_its_text() {
        let err = api_error(502, "  bad gateway\n", None);
        assert_eq!(err.to_string(), "api error (HTTP 502): bad gateway");
        assert_eq!(err.status(), Some(502));
        assert!(err.code().is_none());
    }

    #[test]
    fn a_leader_hint_reaches_the_message_and_the_predicate() {
        let err = api_error(
            421,
            r#"{"code":"NOT_LEADER","message":"not the leader"}"#,
            Some("10.0.0.2:7070".to_string()),
        );
        assert_eq!(err.leader_hint(), Some("10.0.0.2:7070"));
        assert!(err.is_retryable());
        assert!(err
            .to_string()
            .ends_with("retry against the leader at 10.0.0.2:7070"));
    }
}
