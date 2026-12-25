//! The MCP server: one sandbox connection, eighteen tools (twenty with a local root) and one resource.
//!
//! Every tool is a thin mapping from its arguments to one call of [`beyond_sandbox`] (raw exec,
//! the file helpers, jobs) and from its outcome to a structured result. The connection is made on
//! the first call that needs it, so a server whose sandbox is down (or whose token is wrong) still
//! starts, lists its tools, and answers each call with the error kind (`transport`, `auth`).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use beyond_sandbox::exec_endpoint::conditional::FileRequest;
use beyond_sandbox::exec_endpoint::jobs::{
    JobError, JobId, JobScope, JobSpec, JobStatus, READ_MAX, StdinWrite,
};
use beyond_sandbox::fs::shell::{Capabilities, SearchEngine, ShellFs};
use beyond_sandbox::fs::{FileKind, FsBackend, FsError, SearchQuery};
use beyond_sandbox::{HttpExec, Sandbox, TokenSource};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, ListResourcesResult, ReadResourceRequestParams,
    ReadResourceResponse, ReadResourceResult, ResourceContents, ServerCapabilities, ServerConfig,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler, schemars, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::conditional;
use crate::config::{CapsOverride, Config, Token};
use crate::error::{ToolError, reply};

/// The resource that reports what the connected sandbox can do.
pub const CAPABILITIES_URI: &str = "sandbox://capabilities";

/// How much of a file `read_file` returns unless asked for more: the same 128 KiB a job read
/// returns, which is also the head the exec client keeps whole.
pub const DEFAULT_READ_MAX: usize = READ_MAX;
/// How many entries `list_dir` returns unless asked for more.
pub const DEFAULT_LIST_LIMIT: usize = 1000;
/// How many hits `search` returns unless asked for more (the spec's default).
pub const DEFAULT_SEARCH_LIMIT: usize = 100;

/// Single-run operations for the embedding client. Removal never stops work.
#[derive(Clone, Copy)]
pub enum RunAction {
    Stop,
    Remove,
}

type Out = Result<Value, ToolError>;

/// A connected sandbox, with what the capabilities resource needs from it.
struct Target {
    native_files: std::sync::atomic::AtomicBool,
    http: Arc<HttpExec>,
    sandbox: Sandbox,
    /// File helpers whose probe results were overridden (`SANDBOX_CAPS`); `None` otherwise.
    files: Option<ShellFs>,
}

impl Target {
    fn files(&self) -> &ShellFs {
        self.files.as_ref().unwrap_or_else(|| self.sandbox.files())
    }
}

struct Inner {
    config: Config,
    target: Mutex<Option<Arc<Target>>>,
}

/// The server. Cloning shares the one sandbox connection.
#[derive(Clone)]
pub struct SandboxMcp {
    inner: Arc<Inner>,
    tool_router: ToolRouter<Self>,
}

// ---- arguments ------------------------------------------------------------------------------

/// An optional tool argument: omit the key or send a value — never JSON `null`.
///
/// Schemars' plain `Option<T>` advertises `type: [T, "null"]`, which invites models to send null.
/// This wrapper keeps Rust `Option` ergonomics while the schema is omit-or-T only.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(transparent)]
struct Opt<T>(Option<T>);

impl<T> Opt<T> {
    fn into_inner(self) -> Option<T> {
        self.0
    }

    fn unwrap_or(self, default: T) -> T {
        self.0.unwrap_or(default)
    }

    fn unwrap_or_default(self) -> T
    where
        T: Default,
    {
        self.0.unwrap_or_default()
    }

    fn map_or<U, F: FnOnce(T) -> U>(self, default: U, f: F) -> U {
        self.0.map_or(default, f)
    }

    fn as_deref(&self) -> Option<&T::Target>
    where
        T: std::ops::Deref,
    {
        self.0.as_deref()
    }
}

impl<T: JsonSchema> JsonSchema for Opt<T> {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        T::schema_name()
    }
    fn schema_id() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Owned(format!("Opt<{}>", T::schema_id()))
    }
    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        T::json_schema(generator)
    }
    fn inline_schema() -> bool {
        true
    }
    fn _schemars_private_non_optional_json_schema(
        generator: &mut schemars::SchemaGenerator,
    ) -> schemars::Schema {
        T::_schemars_private_non_optional_json_schema(generator)
    }
    fn _schemars_private_is_option() -> bool {
        true
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UploadArgs {
    /// Relative path in the authorized local folder. A directory uploads its contents.
    /// Use `.` only when copying the whole authorized folder.
    local: String,
    /// Absolute destination directory in the sandbox. Use the requested project path,
    /// never the filesystem root `/`. Missing directories are created.
    remote_dir: String,
    /// When `local` is a directory: upload only these entries of it, each by its own name.
    only: Opt<Vec<String>>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DownloadArgs {
    /// A directory (its contents) or file of the sandbox (absolute).
    remote_path: String,
    /// The directory of this machine to extract into, relative to the server's local root;
    /// created if missing.
    local_dir: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecArgs {
    /// The whole shell command line, run with `sh -c`: pipes, `&&`, redirects, quoting, `cd` and
    /// environment variables all work, e.g. `cd app && python -m pytest -q 2>&1 | tail -20`. This is
    /// the one string you would type at a prompt; there is no separate argument list.
    command: String,
    /// Working directory. Default: the sandbox's own.
    cwd: Opt<String>,
    /// Kill the command after this many milliseconds. Default 120000.
    timeout_ms: Opt<u64>,
    /// Text for the command's standard input.
    stdin: Opt<String>,
    /// Bytes for the command's standard input, base64. Use instead of `stdin` for binary data.
    stdin_base64: Opt<String>,
    /// Environment variables for this command only, over the sandbox's own: names are
    /// `[A-Za-z_][A-Za-z0-9_]*` and must not start `EXECD_`. Not combinable with stdin.
    env: Opt<std::collections::BTreeMap<String, String>>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReadFileArgs {
    /// Absolute path, or relative to the sandbox's working directory.
    path: String,
    /// Byte offset to start at. Default 0.
    offset: Opt<u64>,
    /// The most bytes to return. Default 131072. When the file is longer, `eof` is false: call
    /// again with `offset` set to the `next_offset` you were given.
    max: Opt<u64>,
    /// `utf8` (default) returns text when the bytes are valid UTF-8 and base64 otherwise; `base64`
    /// always returns base64. The result's `encoding` says which you got.
    encoding: Opt<String>,
}

// An explicit null must never silently remove a write guard.
fn deserialize_version<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Opt<String>, D::Error> {
    String::deserialize(d).map(|s| Opt(Some(s)))
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriteFileArgs {
    /// Absolute path, or relative to the sandbox's working directory.
    path: String,
    /// The new contents as text. Give this or `content_base64`.
    content: Opt<String>,
    /// The new contents as base64, for binary files.
    content_base64: Opt<String>,
    /// Replace only the exact version from read_file. On conflict, read again and reconcile.
    #[serde(default, deserialize_with = "deserialize_version")]
    #[schemars(with = "Opt<String>")]
    if_version: Opt<String>,
    /// Compare only the mtime from stat. Equal timestamps can hide edits. Prefer if_version.
    if_unchanged_since: Opt<f64>,
    /// Write only if no file exists at `path` yet (kind `conflict` if one does). Default false.
    /// Use at most one of create_only, if_version and if_unchanged_since.
    create_only: Opt<bool>,
    /// Create missing parent directories (`mkdir -p`). Default true. With false, a missing parent
    /// fails with kind `not_found` and a detail naming the directory.
    create_parents: Opt<bool>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EditFileArgs {
    /// Path of an existing text file that fits in memory as UTF-8 text. For large or binary files
    /// use `read_file` windows and `write_file`, or `exec`.
    path: String,
    /// The exact text to replace. Must occur once, unless `replace_all` is true.
    old_str: String,
    /// The text to put in its place.
    new_str: String,
    /// Replace every occurrence instead of requiring exactly one. Default false.
    replace_all: Opt<bool>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListDirArgs {
    /// The directory.
    path: String,
    /// Include entries whose names start with a dot. Default false.
    include_hidden: Opt<bool>,
    /// The most entries to return. Default 1000; `truncated` says when there were more.
    limit: Opt<u64>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PathArgs {
    /// Absolute path, or relative to the sandbox's working directory.
    path: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RemovePathArgs {
    /// One literal path in the sandbox. Name the final entry without a trailing slash.
    path: String,
    /// Allow removal of a nonempty directory and all contents. Default false.
    recursive: Opt<bool>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SearchArgs {
    /// What to find: a regular expression, or plain text with `literal`.
    pattern: String,
    /// The directory to search under. Default: the sandbox's working directory.
    path: Opt<String>,
    /// Lines of context before and after each match. Default 0.
    context: Opt<u64>,
    /// Lines of context before each match; overrides `context`.
    before: Opt<u64>,
    /// Lines of context after each match; overrides `context`.
    after: Opt<u64>,
    /// The most hits to return (context lines count). Default 100; `truncated` says when there were more.
    limit: Opt<u64>,
    /// Treat `pattern` as plain text. Default false.
    literal: Opt<bool>,
    /// Ignore case. Default false.
    ignore_case: Opt<bool>,
    /// Only search files whose names match this glob, e.g. `*.rs`.
    glob: Opt<String>,
    /// Search every file except those matching `glob`. Default false.
    glob_exclude: Opt<bool>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobStartArgs {
    /// The whole shell command line, run with `sh -c`: pipes, `&&`, redirects, quoting and `cd` all
    /// work, e.g. `npm run dev` or `cd app && make 2>&1`. There is no separate argument list.
    command: String,
    /// Working directory. Default: the sandbox's own.
    cwd: Opt<String>,
    /// A short note shown in `job_list`.
    label: Opt<String>,
    /// The job's id: 1 to 64 characters of [0-9a-z_-]. Defaults to a stable ID with an idempotency key, otherwise a random ID.
    id: Opt<String>,
    /// The group the job belongs to. Default: this server's.
    scope: Opt<String>,
    /// Environment variables for this job only, over the sandbox's own (names as for exec).
    env: Opt<std::collections::BTreeMap<String, String>>,
    /// Keep the job's standard input open for `job_write`. Default false: the job reads EOF.
    stdin_open: Opt<bool>,
    /// Retry the same request in the same scope with this key (1 to 128 characters of
    /// [0-9A-Za-z._:-]) while the guest retains the job. Changed commands conflict.
    /// After removal or reboot, check the result before starting again. Default: a fresh key.
    idempotency_key: Opt<String>,
    /// Make this a log source for `job_logs`: 1 to 64 characters of [0-9a-z_-], unique among the scope's
    /// jobs that have not ended (else `conflict`). Each start of a name is the next `run`; the answer says
    /// which. An unnamed job is read by `job_logs` under its id.
    name: Opt<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobWriteArgs {
    /// The job's id; it must have been started with `stdin_open`.
    id: String,
    /// The position in the job's input stream of the first byte of this write: 0 for the first
    /// write, then the previous `written`. A repeat of a write applies nothing twice. Leave it out
    /// to take the input over from another client and write where it stands.
    at: Opt<u64>,
    /// The `fence` an earlier write returned, if it returned one.
    fence: Opt<u64>,
    /// Text to write.
    content: Opt<String>,
    /// Bytes to write, base64, instead of `content`. At most 128 KiB.
    content_base64: Opt<String>,
    /// Close the job's input after this write. Default false.
    eof: Opt<bool>,
    /// The group the job belongs to. Default: this server's.
    scope: Opt<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobSignalArgs {
    /// The jobs to signal.
    ids: Vec<String>,
    /// One of SIGHUP, SIGINT, SIGQUIT, SIGUSR1, SIGUSR2, SIGTERM, SIGKILL.
    signal: String,
    /// The group the jobs belong to. Default: this server's.
    scope: Opt<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobListArgs {
    /// The group to list. Default: this server's.
    scope: Opt<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobOutputArgs {
    /// Read only this run from job_start or job_list. Returns the job_attach page shape,
    /// including mark, from and gap. A reused ID is not_found. Omit only to read by ID.
    mark: Opt<String>,
    /// The job's id, from `job_start` or `job_list`.
    id: String,
    /// Byte offset in the job's combined output to start at. Default 0.
    offset: Opt<u64>,
    /// The most bytes to return. Default 131072. Call again with `offset` set to `next_offset`.
    max: Opt<u64>,
    /// `utf8` (default) returns text when the bytes are valid UTF-8 and base64 otherwise; `base64`
    /// always returns base64. The result's `encoding` says which you got.
    encoding: Opt<String>,
    /// The group the job belongs to. Default: this server's.
    scope: Opt<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobAttachArgs {
    /// The job's id, from `job_start` or `job_list`.
    id: String,
    /// The `mark` `job_start` or `job_list` answered. A job of another mark (the id was reused) is
    /// not found, and nothing is read. Default: whichever job holds the id.
    mark: Opt<String>,
    /// Byte offset in the job's combined output to start at. Default 0.
    offset: Opt<u64>,
    /// false: only wait for the job's end and report how it ended; no output is carried and
    /// `from` is where the output ends now. Default true.
    output: Opt<bool>,
    /// Milliseconds to wait for completion after attachment (default 30000). The initial
    /// acknowledgment has a separate 10 second deadline. If still running, resume from `next_offset`.
    timeout_ms: Opt<u64>,
    /// The most output bytes to return. Default 131072.
    max: Opt<u64>,
    /// `utf8` (default) or `base64`, as for `job_output`.
    encoding: Opt<String>,
    /// The group the job belongs to. Default: this server's.
    scope: Opt<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobLogsArgs {
    /// Read only this job: its `name` of `job_start`, or its id when it has none. Default: every job of the scope.
    name: Opt<String>,
    /// Keep only this run of the name (the `run` `job_start` answered). Default: every run.
    run: Opt<u64>,
    /// `stdout`, `stderr` or `both` (default).
    stream: Opt<String>,
    /// Keep only lines this query takes: words and "phrases" (any case), /regex/, field:value on JSON lines
    /// (level:>=warn, status:>=500), AND, OR, -x. `started`, `exited` and `gap` are always given. A space means AND.
    query: Opt<String>,
    /// With each match, up to this many lines (at most 50) before and after it, such as a stack trace.
    context: Opt<u64>,
    /// Resume after the `cursor` an earlier call with the same filters answered: its lines are not
    /// repeated and none is skipped. Default: from the start of what the sandbox still holds.
    cursor: Opt<String>,
    /// The most lines to read. Default 200, at most 1000. The text returned is also capped near 128 KiB;
    /// `more` says there is more, and the same `cursor` call continues.
    limit: Opt<u64>,
    /// Milliseconds to keep waiting for new lines once caught up (default 0: answer with what exists;
    /// at most 120000). New lines that arrive are returned with the cursor to resume from.
    follow_ms: Opt<u64>,
    /// The group the jobs belong to. Default: this server's. Another scope's jobs are never read.
    scope: Opt<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobRemoveArgs {
    /// The jobs to delete.
    ids: Vec<String>,
    /// A job id to the `mark` it must have: a job of another mark is left alone and reported in
    /// `mismatch`. An id not named here is deleted whatever its mark.
    marks: Opt<std::collections::BTreeMap<String, String>>,
    /// The group the jobs belong to. Default: this server's.
    scope: Opt<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobKillArgs {
    /// The jobs to stop.
    ids: Vec<String>,
    /// Also delete the stopped jobs and their output. Default false.
    remove: Opt<bool>,
    /// The group the jobs belong to. Default: this server's.
    scope: Opt<String>,
}

// ---- helpers --------------------------------------------------------------------------------

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

fn kind_name(k: FileKind) -> &'static str {
    match k {
        FileKind::File => "file",
        FileKind::Dir => "dir",
        FileKind::Other => "other",
    }
}

/// Epoch seconds with the nanoseconds `stat` reports, as the double every client compares.
fn epoch_secs(t: std::time::SystemTime) -> f64 {
    beyond_sandbox::fs::epoch_f64(t)
}

/// A count from a tool argument, as `usize`.
fn count(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn decode(what: &str, b64: &str) -> Result<Vec<u8>, ToolError> {
    B64.decode(b64)
        .map_err(|e| ToolError::invalid(format!("`{what}` is not base64: {e}")))
}

/// Bytes as the tool result carries them: `(encoding, content, bytes used)`. In `auto` mode text is
/// text, and a read that ended in the middle of a multi-byte character gives that character up (the
/// caller continues at `offset + bytes`); anything else is base64.
fn payload(
    bytes: &[u8],
    encoding: Option<&str>,
) -> Result<(&'static str, String, usize), ToolError> {
    match encoding {
        None | Some("utf8") => match std::str::from_utf8(bytes) {
            Ok(s) => Ok(("utf8", s.to_string(), bytes.len())),
            Err(e) if e.error_len().is_none() && e.valid_up_to() > 0 => {
                let n = e.valid_up_to();
                Ok(("utf8", String::from_utf8_lossy(&bytes[..n]).into_owned(), n))
            }
            Err(_) => Ok(("base64", B64.encode(bytes), bytes.len())),
        },
        Some("base64") => Ok(("base64", B64.encode(bytes), bytes.len())),
        Some(other) => Err(ToolError::invalid(format!(
            "`encoding` must be \"utf8\" or \"base64\", not {other:?}"
        ))),
    }
}

/// Command output as the result carries it: text when the bytes are UTF-8, base64 (marked) when not.
fn text_or_base64(bytes: Vec<u8>) -> (&'static str, String) {
    match String::from_utf8(bytes) {
        Ok(s) => ("utf8", s),
        Err(e) => ("base64", B64.encode(e.into_bytes())),
    }
}

fn state_of(s: JobStatus) -> (&'static str, Option<i32>) {
    match s {
        JobStatus::Running => ("running", None),
        JobStatus::ShellExited(c) => ("exited", Some(c)),
        JobStatus::Ended(c) => ("ended", Some(c)),
        JobStatus::Lost => ("lost", None),
        JobStatus::Gone => ("gone", None),
    }
}

// Reads can stop before a partial UTF-8 character. A follow stream can also
// deliver a whole frame past max. Keep absolute offsets, only for returned bytes.
fn put_stderr_ranges(obj: &mut Value, ranges: &[(u64, u64)], first: u64, used: usize) {
    let next = first.saturating_add(used as u64);
    let visible: Vec<_> = ranges
        .iter()
        .filter_map(|&(at, len)| {
            let start = at.max(first);
            let end = at.saturating_add(len).min(next);
            (start < end).then(|| json!([start, end - start]))
        })
        .collect();
    if !visible.is_empty() {
        obj["stderr_ranges"] = Value::Array(visible);
    }
}

#[test]
fn stderr_ranges_exclude_other_pages_and_keep_absolute_offsets() {
    for (first, expected) in [(0, Value::Null), (3, json!([[5, 1]])), (6, json!([[6, 3]]))] {
        let mut page = json!({});
        put_stderr_ranges(&mut page, &[(5, 4)], first, 3);
        assert_eq!(page["stderr_ranges"], expected);
    }
}

/// `signal` in a job answer: present only for a job a signal killed (its `code` is then 128 + signal).
fn put_signal(obj: &mut Value, signal: Option<i32>) {
    if let Some(s) = signal {
        obj["signal"] = json!(s);
    }
}

/// Whether a failed write says its parent directory does not exist (FILES-OVER-EXEC.md section 5.3).
fn is_missing_parent(detail: &str) -> bool {
    detail.contains(": parent directory ") && detail.contains(" does not exist")
}

fn transfer(t: beyond_sandbox::Transfer) -> Value {
    let skipped: Vec<Value> = t
        .skipped_links
        .iter()
        .map(|l| json!({ "path": l.path, "target": l.target }))
        .collect();
    json!({ "files": t.files, "dirs": t.dirs, "links": t.links, "bytes": t.bytes,
        "skipped_links": skipped, "skipped_link_count": t.skipped_link_count })
}

/// A job name has an id's grammar (1 to 64 characters of `[0-9a-z_-]`).
fn job_name(s: &str) -> Result<String, ToolError> {
    JobId::parse(s).map(|_| s.to_string()).ok_or_else(|| {
        ToolError::invalid(format!(
            "bad job name {s:?}: 1 to 64 characters of [0-9a-z_-]"
        ))
    })
}

fn job_id(s: &str) -> Result<JobId, ToolError> {
    JobId::parse(s).ok_or_else(|| {
        ToolError::invalid(format!(
            "bad job id {s:?}: 1 to 64 characters of [0-9a-z_-]"
        ))
    })
}

// ---- the server -----------------------------------------------------------------------------

impl SandboxMcp {
    /// The tools advertised for a connection with the given transfer policy.
    pub fn catalog(local_root: bool) -> Vec<rmcp::model::Tool> {
        Self::router(local_root).list_all()
    }

    fn router(local: bool) -> ToolRouter<Self> {
        let mut r = Self::tool_router();
        if !local {
            r.remove_route("upload");
            r.remove_route("download");
        }
        r
    }

    pub fn new(config: Config) -> Self {
        let local_root_unset = config.local_root.is_none();
        Self {
            inner: Arc::new(Inner {
                config,
                target: Mutex::new(None),
            }),
            tool_router: Self::router(!local_root_unset),
        }
    }

    /// The sandbox, connected on first use. A failed connection is not remembered: the next call
    /// tries again (the endpoint may come up, the token command may start working).
    async fn target(&self) -> Result<Arc<Target>, ToolError> {
        let mut slot = self.inner.target.lock().await;
        if let Some(t) = &*slot {
            return Ok(t.clone());
        }
        let c = &self.inner.config;
        let mut http = HttpExec::new(&c.url).map_err(ToolError::invalid)?;
        if let Some(token) = &c.traffic_token {
            http = http.with_header("Beyond-Traffic-Access-Token", token.as_str());
        }
        match &c.token {
            Token::None => {}
            Token::Fixed(t) => http = http.bearer(TokenSource::fixed(t.clone())),
            Token::Command(cmd) => {
                http = http.bearer(TokenSource::command(["sh", "-c", cmd.as_str()]));
            }
        }
        let http = Arc::new(http);
        let sandbox = Sandbox::over(http.clone()).await?;
        let files = override_caps(&sandbox, &c.caps).await?;
        let target = Arc::new(Target {
            native_files: Default::default(),
            http,
            sandbox,
            files,
        });
        *slot = Some(target.clone());
        Ok(target)
    }

    fn scope(&self, name: Option<&str>) -> Result<JobScope, ToolError> {
        let c = &self.inner.config;
        let name = name.unwrap_or(&c.jobs_scope);
        let ok = !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_lowercase() || b == b'-');
        if !ok {
            return Err(ToolError::invalid(format!(
                "bad scope {name:?}: 1 to 64 characters of [0-9a-z-]"
            )));
        }
        Ok(JobScope::under(
            beyond_sandbox::exec_endpoint::jobs::JOBS_ROOT,
            name,
        ))
    }

    /// Embedding API for clients that expose only exact-run controls. The
    /// caller supplies the identity from start/list, never a newly looked-up mark.
    pub async fn control_run(
        &self,
        scope: &str,
        id: &str,
        mark: &str,
        action: RunAction,
    ) -> Result<Value, ToolError> {
        let scope = self.scope(Some(scope))?;
        let id = job_id(id)?;
        if mark.is_empty() || mark.len() > 32 || !mark.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ToolError::invalid("invalid run mark"));
        }
        let t = self.target().await?;
        let response = match action {
            RunAction::Stop => t.http.stop_marked_job(&scope, &id, mark).await,
            RunAction::Remove => t.http.get_native_job(&scope, &id).await,
        };
        let unsupported = || {
            ToolError::new(
                "unsupported",
                "This guest cannot enforce the run guard. Do not retry by job name.",
            )
        };
        let stale = || {
            ToolError::new(
                "stale_run",
                "A different run holds this name. It was left alone.",
            )
        };
        let running = || {
            ToolError::new(
                "running",
                "This run is still active. Stop it before removing its output.",
            )
        };
        let uncertain = || {
            ToolError::new(
                "transport",
                "Outcome unknown. Inspect this run before acting again.",
            )
        };
        let (status, body) = response.map_err(|e| match e.kind() {
            std::io::ErrorKind::Unsupported => unsupported(),
            _ => uncertain(),
        })?;
        let doc = serde_json::from_slice::<Value>(&body).unwrap_or_default();
        match (status, doc["error"]["code"].as_str()) {
            (200, _) => (),
            (409, Some("mark_mismatch")) => return Err(stale()),
            (404, Some("job_not_found")) => {
                return Err(ToolError::new(
                    "run_not_found",
                    "This run is no longer retained.",
                ));
            }
            (400 | 404 | 405 | 501, _) => return Err(unsupported()),
            (401 | 403, _) => return Err(ToolError::new("auth", "Guest access denied.")),
            _ => return Err(uncertain()),
        }
        match action {
            RunAction::Stop => {
                let survivors = doc["survivors"].as_array().ok_or_else(uncertain)?;
                if !survivors.is_empty() {
                    return Err(ToolError::new(
                        "survivors",
                        "Processes survived the stop. Check this run before continuing.",
                    ));
                }
                Ok(json!({"state":"ended"}))
            }
            RunAction::Remove => {
                // All REST guests support marked RPC removal. Earlier RPC-only
                // guests may ignore marks and must never receive this mutation.
                // The read detects support. Only the remove itself enforces identity.
                if doc["id"] != id.as_str() || !doc["mark"].is_string() {
                    return Err(unsupported());
                }
                if doc["mark"] != mark {
                    return Err(stale());
                }
                match doc["state"].as_str() {
                    Some("running") => return Err(running()),
                    Some("ended") => (),
                    _ => return Err(unsupported()),
                }
                let result = t
                    .sandbox
                    .jobs()?
                    .remove(
                        &scope,
                        std::slice::from_ref(&id),
                        &[(id.clone(), mark.to_owned())],
                    )
                    .await
                    .map_err(|_| uncertain())?;
                if !result.mismatch.is_empty() {
                    return Err(stale());
                }
                if !result.running.is_empty() {
                    return Err(running());
                }
                Ok(json!({"state":"removed"}))
            }
        }
    }

    /// What the connected sandbox has: the capabilities resource. The first call looks at the
    /// sandbox's tools, in one command.
    pub async fn capabilities(&self) -> Out {
        let t = self.target().await?;
        let caps = t.files().capabilities().await?;
        Ok(json!({
            "search_engine": search_engine_name(caps.search_engine()),
            "find_printf": caps.find_printf,
            "read_window": !caps.no_read_window,
        }))
    }
}

fn search_engine_name(engine: SearchEngine) -> &'static str {
    match engine {
        SearchEngine::Ripgrep => "rg",
        SearchEngine::PosixGrep => "grep",
        SearchEngine::BusyboxGrep => "busybox-grep",
    }
}

/// The file helpers with their probe results replaced, or `None` when nothing is overridden.
async fn override_caps(sandbox: &Sandbox, o: &CapsOverride) -> Result<Option<ShellFs>, ToolError> {
    if *o == CapsOverride::default() {
        return Ok(None);
    }
    let mut caps: Capabilities = sandbox.files().capabilities().await?;
    if let Some(f) = o.find_printf {
        caps.find_printf = f;
    }
    match o.search_engine.as_deref() {
        Some("rg") => {
            caps.rg = true;
            caps.grep_null = true;
        }
        Some("grep") => {
            caps.rg = false;
            caps.grep_null = true;
        }
        Some("busybox-grep") => {
            caps.rg = false;
            caps.grep_null = false;
        }
        _ => {}
    }
    Ok(Some(ShellFs::with_capabilities(
        sandbox.raw().clone(),
        caps,
    )))
}

type ToolReply = Result<rmcp::model::CallToolResult, ErrorData>;

#[tool_router]
impl SandboxMcp {
    #[tool(
        name = "exec",
        description = "Run a shell command line in the sandbox (sh -c) and wait for it. `command` is the one string you would type at a prompt, e.g. `cd app && python -m pytest -q 2>&1 | tail -20`; pipes, &&, redirects and quotes work, and there is no separate args parameter. Returns exit_code, stdout and stderr, each with its encoding (utf8, or base64 when the bytes are not UTF-8); a non-zero exit is a normal result, not an error, and 127 means the command was not found. The whole output comes back, so for long-running or noisy commands use job_start and page the output with job_output.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn exec(&self, Parameters(a): Parameters<ExecArgs>) -> ToolReply {
        // Preserve the gateway delay for clients waiting on readiness. The command
        // itself may have side effects, so never retry it here.
        let mut retry_after = None;
        let mut result = reply(self.do_exec(a, &mut retry_after).await);
        if let Some(delay) = retry_after
            && let Some(body) = result.structured_content.as_mut()
        {
            body["error"]["retry_after_s"] = json!(delay);
            return Ok(rmcp::model::CallToolResult::structured_error(body.take()));
        }
        Ok(result)
    }

    #[tool(
        name = "read_file",
        description = "Read bytes of a file. Returns content, encoding (utf8, or base64 when the bytes are not UTF-8), bytes, eof and next_offset. When present, pass version to write_file as if_version for safe replacement. Restart paged reads if version changes. At most max bytes (default 131072) come back: if eof is false, call again with offset = next_offset. Fails with not_found, is_directory or permission_denied.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn read_file(&self, Parameters(a): Parameters<ReadFileArgs>) -> ToolReply {
        Ok(reply(self.do_read(a).await))
    }

    #[tool(
        name = "write_file",
        description = "Write content or content_base64 atomically, preserving permissions. Missing parents are created by default. For partial changes use edit_file. create_only requires an absent file. Prefer if_version from read_file for replacement. if_unchanged_since only checks mtime. Choose one guard. Guards require native execd conditional files. On conflict read again. On unsupported stop instead of dropping a guard.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn write_file(&self, Parameters(a): Parameters<WriteFileArgs>) -> ToolReply {
        Ok(reply(self.do_write(a).await))
    }

    #[tool(
        name = "edit_file",
        description = "Replace old_str in an existing UTF-8 file up to 16 MiB. Match exactly once or set replace_all. Uses native execd conditional files. On conflict reread before editing. On unsupported stop instead of overwriting the file.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn edit_file(&self, Parameters(a): Parameters<EditFileArgs>) -> ToolReply {
        Ok(reply(self.do_edit(a).await))
    }

    #[tool(
        name = "list_dir",
        description = "List a directory: entries with name, kind (file, dir or other) and size in bytes, sorted by name. Hidden entries are left out unless include_hidden. At most limit entries (default 1000); truncated says when there were more.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn list_dir(&self, Parameters(a): Parameters<ListDirArgs>) -> ToolReply {
        Ok(reply(self.do_list(a).await))
    }

    #[tool(
        name = "stat",
        description = "Describe a path. Returns exists; when it does, kind (file, dir or other), size in bytes, mtime (epoch seconds, with the fraction the filesystem records) and whether the sandbox user can write it. A missing path is exists: false, not an error.",
        annotations(read_only_hint = true, idempotent_hint = true, open_world_hint = false)
    )]
    async fn stat(&self, Parameters(a): Parameters<PathArgs>) -> ToolReply {
        Ok(reply(self.do_stat(a).await))
    }

    #[tool(
        name = "search",
        description = "Search file contents under a directory for a regular expression (ripgrep when the sandbox has it, grep otherwise). Returns search_engine (rg, grep, or busybox-grep; rg honours .gitignore), hits with path, line, text and is_match (false for context lines), and truncated. At most limit hits (default 100). Fails with kind invalid_query for a bad pattern or glob.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn search(&self, Parameters(a): Parameters<SearchArgs>) -> ToolReply {
        Ok(reply(self.do_search(a).await))
    }

    #[tool(
        name = "mkdir",
        description = "Create a directory and any missing parents. Succeeds if it already exists.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn mkdir(&self, Parameters(a): Parameters<PathArgs>) -> ToolReply {
        Ok(reply(self.do_mkdir(a).await))
    }

    #[tool(
        name = "remove_path",
        description = "Delete one current sandbox file, symlink or empty directory. A symlink itself is removed. Use recursive only when the entire tree should be deleted. No version guard. Never repeat an uncertain deletion because the path may have been replaced. Requires native execd files.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn remove_path(&self, Parameters(a): Parameters<RemovePathArgs>) -> ToolReply {
        Ok(reply(self.do_remove_path(a).await))
    }

    #[tool(
        name = "upload",
        description = "Copy a directory or file of the server's machine (a path under its local root) into a sandbox directory, as a tar stream: modes, symlinks and empty directories survive, large trees stream to a staged guest archive. On conflict, inspect file and directory collisions. Unsupported guests refuse the transfer. Returns files, dirs, links and bytes. Merges into a destination that exists; a destination that is a file fails with not_a_directory.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn upload(&self, Parameters(a): Parameters<UploadArgs>) -> ToolReply {
        Ok(reply(self.do_upload(a).await))
    }

    #[tool(
        name = "download",
        description = "Copy a sandbox directory (its contents) or file into a directory of the server's machine (a path under its local root), as a tar stream. Links are copied as links and never followed, and nothing is written outside the target. A link whose target is absolute or leads out of the directory is not made: it is listed in skipped_links (the first 1000) and counted in skipped_link_count. Returns files, dirs, links, bytes and those two.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn download(&self, Parameters(a): Parameters<DownloadArgs>) -> ToolReply {
        Ok(reply(self.do_download(a).await))
    }

    #[tool(
        name = "job_start",
        description = "Start a shell command line (sh -c, like exec) that keeps running after this call returns; the sandbox keeps it and its output. Returns the job id. Read output with job_output, check on it with job_list, stop it with job_kill. Use this for servers, builds and anything slower than a few seconds.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn job_start(&self, Parameters(a): Parameters<JobStartArgs>) -> ToolReply {
        Ok(reply(self.do_job_start(a).await))
    }

    #[tool(
        name = "job_list",
        description = "List jobs. Check more for the count of omitted ended jobs before claiming the list is complete. Rows include id, state (running, exited, ended, lost or gone), code (the exit status once ended), signal (only when a signal killed the job's shell: code is then 128 + signal, and a job that merely exited 137 has no signal), label, started and ended (epoch seconds). exited means the shell is done but processes it started still run.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn job_list(&self, Parameters(a): Parameters<JobListArgs>) -> ToolReply {
        Ok(reply(self.do_job_list(a).await))
    }

    #[tool(
        name = "job_output",
        description = "Read a job's output (stdout and stderr together) from a byte offset. Pass mark from job_start or job_list to read only that run. Marked reads return a job_attach page as soon as output is available, or running after 250 ms without output. Unmarked reads select the current job by ID and return state, code, signal (only when a signal killed the job's shell: code is then 128 + signal; a job that exited on its own has none), content, encoding (utf8, or base64 when the bytes are not UTF-8), offset, next_offset and end (the output's length so far). At most max bytes (default 131072) per call: to follow a job, call again with offset = next_offset until state is ended.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn job_output(&self, Parameters(a): Parameters<JobOutputArgs>) -> ToolReply {
        Ok(reply(self.do_job_output(a).await))
    }

    #[tool(
        name = "job_attach",
        description = "Wait for a job to end and return its output from an offset, as the sandbox streams it. Names its incarnation: `mark` (from job_start or job_list) makes a job that reused the id not found instead of read. Returns mark and from (where the output starts), then state (ended, or running when timeout_ms passed first), code, signal, content, encoding, next_offset, gap (bytes no longer kept) and stderr_ranges. With output false it only waits and reports how the job ended.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn job_attach(&self, Parameters(a): Parameters<JobAttachArgs>) -> ToolReply {
        Ok(reply(self.do_job_attach(a, false).await))
    }

    #[tool(
        name = "job_logs",
        description = "Read the output of the scope's jobs as one list in time order, with a cursor. Returns entries, each with type and t: line (job, run, stream, offset, line; partial is true for all but the last part of a line over 64 KiB), started, exited (code and signal) and gap (bytes the sandbox no longer held); and cursor and more. skipped_long_lines, when there, is how many lines over 1 MiB a query left out. job is the job's name, or its id. Pass cursor back to continue: no line is repeated and none skipped, even after a dropped connection. follow_ms waits for new lines after catching up. At most limit lines (default 200) and about 128 KiB per call; more says to call again with the cursor. Only the given scope's jobs are read.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn job_logs(&self, Parameters(a): Parameters<JobLogsArgs>) -> ToolReply {
        Ok(reply(self.do_job_logs(a).await))
    }

    #[tool(
        name = "job_remove",
        description = "Delete jobs whose processes are gone, with their output. Returns running (ids left because their processes still run) and mismatch (ids left because their job's mark is not the one named in marks). An id with no job is in neither. Use job_kill to stop a running job.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn job_remove(&self, Parameters(a): Parameters<JobRemoveArgs>) -> ToolReply {
        Ok(reply(self.do_job_remove(a).await))
    }

    #[tool(
        name = "job_kill",
        description = "Stop jobs: SIGTERM, a short grace, then SIGKILL. Returns survivors, the processes still alive afterwards (normally none). Stopping an ended job is not an error. With remove, the jobs and their output are deleted.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn job_kill(&self, Parameters(a): Parameters<JobKillArgs>) -> ToolReply {
        Ok(reply(self.do_job_kill(a).await))
    }

    #[tool(
        name = "job_write",
        description = "Write to the standard input of a job started with stdin_open. `at` is the position in the input stream of the first byte (0, then the previous `written`), so repeating a call changes nothing; leave it out to take the input over from another client and write where it stands. Returns written (how much input the job has taken), closed, and after a takeover fence, to pass to the next writes. With eof the job's input is closed after the write. Not found, a job with no stdin, or a closed input are errors.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn job_write(&self, Parameters(a): Parameters<JobWriteArgs>) -> ToolReply {
        Ok(reply(self.do_job_write(a).await))
    }

    #[tool(
        name = "job_signal",
        description = "Send a signal (SIGHUP, SIGINT, SIGQUIT, SIGUSR1, SIGUSR2, SIGTERM or SIGKILL) to the processes of running jobs, with no wait. Returns sent, the ids that were running. Ended or unknown ids are not errors; use job_kill to stop a job and wait for it.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn job_signal(&self, Parameters(a): Parameters<JobSignalArgs>) -> ToolReply {
        Ok(reply(self.do_job_signal(a).await))
    }
}

impl SandboxMcp {
    async fn do_exec(&self, a: ExecArgs, retry_after: &mut Option<u32>) -> Out {
        let stdin = match (a.stdin.into_inner(), a.stdin_base64.into_inner()) {
            (Some(_), Some(_)) => {
                return Err(ToolError::invalid("give stdin or stdin_base64, not both"));
            }
            (Some(t), None) => Some(t.into_bytes()),
            (None, Some(b)) => Some(decode("stdin_base64", &b)?),
            (None, None) => None,
        };
        let t = self.target().await?;
        let mut cmd = t.sandbox.exec("sh", ["-c".to_string(), a.command]);
        if let Some(cwd) = a.cwd.into_inner() {
            cmd = cmd.cwd(cwd);
        }
        if let Some(ms) = a.timeout_ms.into_inner() {
            cmd = cmd.timeout(Duration::from_millis(ms));
        }
        if let Some(stdin) = stdin {
            cmd = cmd.stdin(stdin);
        }
        for (k, v) in a.env.into_inner().unwrap_or_default() {
            cmd = cmd.env(k, v);
        }
        let r = cmd.run().await.inspect_err(|err| {
            *retry_after = beyond_sandbox::exec_endpoint::endpoint_status(err)
                .filter(|s| s.status == 503 && s.retry_after_s > 0)
                .map(|s| s.retry_after_s);
        })?;
        let (stdout_enc, stdout) = text_or_base64(r.stdout);
        let (stderr_enc, stderr) = text_or_base64(r.stderr);
        Ok(json!({
            "exit_code": r.code,
            "stdout": stdout,
            "stdout_encoding": stdout_enc,
            "stderr": stderr,
            "stderr_encoding": stderr_enc,
        }))
    }

    async fn do_read(&self, a: ReadFileArgs) -> Out {
        let offset = a.offset.unwrap_or(0);
        let max = a.max.map_or(DEFAULT_READ_MAX, count);
        let t = self.target().await?;
        let native = if max == 0 {
            None
        } else {
            match t.http.read_file_window(&a.path, offset, max).await {
                Ok(r) if matches!(r.status, 200 | 206) => Some(r),
                Ok(r) if matches!(r.status, 401 | 403) => {
                    let body = serde_json::from_slice::<Value>(&r.body).unwrap_or_default();
                    if r.status == 403 && body["error"]["code"] == "permission_denied" {
                        // Match the SDK's visibility check. A non-searchable
                        // parent hides its children. Never retry the read.
                        if matches!(t.files().stat(Path::new(&a.path)).await, Ok(None)) {
                            return Err(ToolError::new(
                                "not_found",
                                "File is missing or its parent is inaccessible",
                            ));
                        }
                        return Err(ToolError::new("permission_denied", "File access denied"));
                    }
                    return Err(ToolError::new("auth", "Guest authentication failed"));
                }
                Ok(_) => None,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::Unsupported | std::io::ErrorKind::FileTooLarge
                    ) =>
                {
                    None
                }
                Err(_) => return Err(ToolError::new("transport", "Could not read file window")),
            }
        };
        let (bytes, tag) = match native {
            Some(r) => (r.body, r.tag),
            // Legacy reads cannot establish an exact version. Never attach a separate stat.
            None => (
                t.files()
                    .read_bytes(Path::new(&a.path), offset, max)
                    .await?,
                None,
            ),
        };
        let (encoding, content, used) = payload(&bytes, a.encoding.as_deref())?;
        let mut result = json!({
            "path": a.path,
            "encoding": encoding,
            "content": content,
            "offset": offset,
            "bytes": used,
            "next_offset": offset.saturating_add(used as u64),
            "eof": bytes.len() < max && used==bytes.len(),
        });
        if let Some(tag) = tag.filter(|s| s.len() == 34) {
            t.native_files
                .store(true, std::sync::atomic::Ordering::Relaxed);
            result["version"] = json!(&tag[1..33]);
        }
        Ok(result)
    }

    async fn do_write(&self, a: WriteFileArgs) -> Out {
        let bytes = match (a.content.into_inner(), a.content_base64.into_inner()) {
            (Some(_), Some(_)) => {
                return Err(ToolError::invalid(
                    "give content or content_base64, not both",
                ));
            }
            (Some(t), None) => t.into_bytes(),
            (None, Some(b)) => decode("content_base64", &b)?,
            (None, None) => return Err(ToolError::invalid("give content or content_base64")),
        };
        let n = bytes.len();
        let create_only = a.create_only.unwrap_or(false);
        let expected = a.if_unchanged_since.into_inner();
        let version = a.if_version.into_inner();
        if version
            .as_deref()
            .is_some_and(|v| v.len() != 32 || !v.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(ToolError::invalid(
                "if_version must be a version from read_file",
            ));
        }
        if usize::from(create_only)
            + usize::from(expected.is_some())
            + usize::from(version.is_some())
            > 1
        {
            return Err(ToolError::invalid(
                "choose one of if_version, if_unchanged_since or create_only",
            ));
        }
        if expected.is_some_and(|s| {
            std::time::Duration::try_from_secs_f64(s)
                .ok()
                .and_then(|d| std::time::UNIX_EPOCH.checked_add(d))
                .is_none()
        }) {
            return Err(ToolError::invalid(
                "if_unchanged_since must be a mtime from stat",
            ));
        }
        let t = self.target().await?;
        let files = t.files();
        let path = Path::new(&a.path);
        let create_parents = a.create_parents.unwrap_or(true);
        if create_only {
            // Confirm native support before sending data. execd creates parents
            // implicitly, so honor the opt-out before starting the PUT.
            let parent = path
                .parent()
                .and_then(Path::to_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(".");
            let parent_error = |e: ToolError| {
                if !create_parents && matches!(e.kind, "not_found" | "not_a_directory") {
                    ToolError::new(
                        "not_found",
                        format!("parent directory {parent} does not exist"),
                    )
                } else {
                    e
                }
            };
            match conditional::request(&t.http, parent, FileRequest::Stat).await {
                Ok(_) => {}
                Err(e) if create_parents && e.kind == "not_found" => {}
                Err(e) => return Err(parent_error(e)),
            }
            conditional::request(&t.http, &a.path, FileRequest::Create(bytes))
                .await
                .map_err(parent_error)?;
        } else if let Some(version) = version {
            // A version may arrive from a different session. Probe an unknown
            // guest before sending data. Always use the caller's original tag.
            if !t.native_files.load(std::sync::atomic::Ordering::Relaxed) {
                match conditional::request(&t.http, &a.path, FileRequest::Stat).await {
                    Ok(_) => t
                        .native_files
                        .store(true, std::sync::atomic::Ordering::Relaxed),
                    Err(e) if matches!(e.kind, "not_found" | "not_a_directory") => {
                        return Err(conditional::conflict(false));
                    }
                    Err(e) => return Err(e),
                }
            }
            let tag = format!("\"{version}\"");
            conditional::request(&t.http, &a.path, FileRequest::Replace(&tag, bytes)).await?;
        } else if let Some(mtime) = expected {
            // Pin the version first. Compare with the same clock and precision as
            // the stat tool, then let execd reject any intervening replacement.
            let version = conditional::request(&t.http, &a.path, FileRequest::Stat)
                .await
                .map_err(|e| {
                    if matches!(e.kind, "not_found" | "not_a_directory") {
                        conditional::conflict(false)
                    } else {
                        e
                    }
                })?;
            let current = files.stat(path).await?.and_then(|m| m.mtime);
            if current.map(epoch_secs) != Some(mtime) {
                return Err(conditional::conflict(false));
            }
            conditional::request(&t.http, &a.path, FileRequest::Replace(&version.tag, bytes))
                .await?;
        } else {
            // Only a plain write can use the shell path and retry a missing parent.
            let mut made_parents = false;
            let mut bytes = bytes;
            loop {
                let body = if made_parents {
                    std::mem::take(&mut bytes)
                } else {
                    bytes.clone()
                };
                match files.write_bytes(path, body).await {
                    Ok(()) => break,
                    Err(FsError::Backend(m))
                        if create_parents && !made_parents && is_missing_parent(&m) =>
                    {
                        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                            files.create_dir_all(parent).await?;
                        }
                        made_parents = true;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(json!({ "path": a.path, "bytes": n }))
    }

    async fn do_edit(&self, a: EditFileArgs) -> Out {
        if a.old_str.is_empty() {
            return Err(ToolError::invalid("old_str is empty"));
        }
        let t = self.target().await?;
        let file = conditional::request(&t.http, &a.path, FileRequest::Read).await?;
        let text = String::from_utf8(file.body)
            .map_err(|_| ToolError::invalid(format!("{} is not UTF-8 text", a.path)))?;
        let found = text.matches(a.old_str.as_str()).count();
        let all = a.replace_all.unwrap_or(false);
        if found == 0 {
            return Err(ToolError::invalid("old_str does not occur in the file"));
        }
        if found > 1 && !all {
            return Err(ToolError::invalid(format!(
                "old_str occurs {found} times; add context to make it unique, or set replace_all"
            )));
        }
        let new = text.replace(a.old_str.as_str(), &a.new_str);
        let n = new.len();
        conditional::request(
            &t.http,
            &a.path,
            FileRequest::Replace(&file.tag, new.into_bytes()),
        )
        .await?;
        Ok(json!({ "path": a.path, "replacements": found, "bytes": n }))
    }

    async fn do_list(&self, a: ListDirArgs) -> Out {
        let limit = a.limit.map_or(DEFAULT_LIST_LIMIT, count);
        let t = self.target().await?;
        let mut entries = t
            .files()
            .list_dir(
                Path::new(&a.path),
                limit.saturating_add(1),
                a.include_hidden.unwrap_or(false),
            )
            .await?;
        let truncated = entries.len() > limit;
        entries.truncate(limit);
        entries.sort_by(|x, y| x.name.cmp(&y.name));
        let entries: Vec<Value> = entries
            .iter()
            .map(|e| json!({ "name": e.name, "kind": kind_name(e.kind), "size": e.len }))
            .collect();
        Ok(json!({ "path": a.path, "entries": entries, "truncated": truncated }))
    }

    async fn do_stat(&self, a: PathArgs) -> Out {
        let t = self.target().await?;
        Ok(match t.files().stat(Path::new(&a.path)).await? {
            None => json!({ "path": a.path, "exists": false }),
            Some(m) => json!({
                "path": a.path,
                "exists": true,
                "kind": kind_name(m.kind),
                "size": m.len,
                "mtime": m.mtime.map(epoch_secs),
                "writable": m.writable,
            }),
        })
    }

    async fn do_search(&self, a: SearchArgs) -> Out {
        let context = a.context.unwrap_or(0);
        let q = SearchQuery {
            pattern: a.pattern,
            literal: a.literal.unwrap_or(false),
            ignore_case: a.ignore_case.unwrap_or(false),
            glob: a
                .glob
                .into_inner()
                .map(|g| (g, a.glob_exclude.unwrap_or(false))),
            root: PathBuf::from(a.path.as_deref().unwrap_or(".")),
            limit: a.limit.map_or(DEFAULT_SEARCH_LIMIT, count),
            before: count(a.before.unwrap_or(context)),
            after: count(a.after.unwrap_or(context)),
        };
        let t = self.target().await?;
        let files = t.files();
        let engine = search_engine_name(files.capabilities().await?.search_engine());
        let o = files.search(&q).await?;
        let hits: Vec<Value> = o
            .hits
            .iter()
            .map(|h| {
                json!({
                    "path": h.path.to_string_lossy(), "line": h.line,
                    "text": h.text, "is_match": h.is_match,
                })
            })
            .collect();
        Ok(json!({
            "search_engine": engine,
            "hits": hits,
            "truncated": o.truncated,
            "note": o.first_error,
        }))
    }

    async fn do_remove_path(&self, a: RemovePathArgs) -> Out {
        if a.path.contains('\0') || matches!(a.path.rsplit('/').next(), Some("" | "." | "..")) {
            return Err(ToolError::invalid(
                "Name a single entry without a trailing slash, . or ..",
            ));
        }
        let t = self.target().await?;
        conditional::remove(&t.http, &a.path, a.recursive.unwrap_or(false)).await?;
        Ok(json!({"path": a.path, "removed": true}))
    }

    async fn do_mkdir(&self, a: PathArgs) -> Out {
        let t = self.target().await?;
        t.files().create_dir_all(Path::new(&a.path)).await?;
        Ok(json!({ "path": a.path }))
    }

    /// A path the model named, under the local root: relative, no `..`, and no existing component
    /// that is a link leaving the root.
    fn local_path(&self, p: &str) -> Result<PathBuf, ToolError> {
        let root = self.inner.config.local_root.as_ref().ok_or_else(|| {
            ToolError::invalid("the server has no SANDBOX_LOCAL_ROOT: upload and download are off")
        })?;
        let rel = Path::new(p);
        let mut out = root.clone();
        for c in rel.components() {
            match c {
                std::path::Component::Normal(n) => out.push(n),
                std::path::Component::CurDir => {}
                _ => {
                    return Err(ToolError::invalid(format!(
                        "{p:?} must be a relative path below the local root, without `..`"
                    )));
                }
            }
        }
        // The deepest part that exists, resolved, must still be inside the root.
        let real_root = root.canonicalize()?;
        let mut probe = out.clone();
        loop {
            match probe.canonicalize() {
                Ok(real) => {
                    if !real.starts_with(&real_root) {
                        return Err(ToolError::invalid(format!(
                            "{p:?} leaves the local root through a link"
                        )));
                    }
                    break;
                }
                Err(_) if !probe.pop() => break,
                Err(_) => {}
            }
        }
        Ok(out)
    }

    async fn do_upload(&self, a: UploadArgs) -> Out {
        let local = self.local_path(&a.local)?;
        let sources = if local.is_dir() {
            match a.only.into_inner() {
                None => beyond_sandbox::Sources::Dir(local),
                Some(names) => {
                    let mut paths = Vec::new();
                    for n in names {
                        if n.contains('/') || n == ".." || n == "." || n.is_empty() {
                            return Err(ToolError::invalid(format!(
                                "`only` names entries of the directory, not paths: {n:?}"
                            )));
                        }
                        paths.push(local.join(n));
                    }
                    beyond_sandbox::Sources::Paths(paths)
                }
            }
        } else {
            beyond_sandbox::Sources::Paths(vec![local])
        };
        let t = self.target().await?;
        use beyond_sandbox::bulk::{ArchiveUpload, upload_staged};
        let unsupported = || {
            ToolError::new(
                "unsupported",
                "Upload requires guest archive support. No shell fallback.",
            )
        };
        let unknown = || {
            ToolError::new(
                "transport",
                "Upload outcome unknown. Inspect the destination before retrying.",
            )
        };
        let response = match upload_staged(&t.http, sources, &a.remote_dir).await {
            Ok(ArchiveUpload::Applied(counts)) => return Ok(transfer(counts)),
            Ok(ArchiveUpload::Rejected(r)) => r,
            Err(beyond_sandbox::BulkError::Io(e))
                if e.kind() == std::io::ErrorKind::Unsupported =>
            {
                return Err(unsupported());
            }
            Err(beyond_sandbox::BulkError::Io(e)) if e.kind() == std::io::ErrorKind::Other => {
                return Err(unknown());
            }
            Err(e) => return Err(e.into()),
        };
        let body = serde_json::from_slice::<Value>(&response.body).unwrap_or_default();
        Err(match (response.status, body["error"]["code"].as_str()) {
            (409, Some("archive_conflict")) => {
                // The guest groups root and member collisions together. Inspect
                // only on conflict, never parse human-readable error text.
                let root = t
                    .http
                    .conditional_file(a.remote_dir.trim_end_matches('/'), FileRequest::Stat)
                    .await
                    .ok()
                    .filter(|r| r.status == 200)
                    .and_then(|r| serde_json::from_slice::<Value>(&r.body).ok());
                if root.is_some_and(|v| matches!(v["kind"].as_str(), Some("file" | "other"))) {
                    ToolError::new(
                        "not_a_directory",
                        "The upload destination is not a directory.",
                    )
                } else {
                    ToolError::new(
                        "conflict",
                        "Upload refused. A directory conflicts with a non-directory. Choose a clean destination or resolve the collision.",
                    )
                }
            }
            (_, Some("not_a_directory")) => ToolError::new(
                "not_a_directory",
                "The destination or a parent is not a directory.",
            ),
            (404, _) | (405, _) | (501, _) => unsupported(),
            (401, _) => ToolError::new("auth", "Guest authentication failed"),
            // The guest names it, whether it refused at the start or a mount inside the destination
            // stopped the merge.
            _ if body["error"]["message"]
                .as_str()
                .is_some_and(|s| s.to_ascii_lowercase().contains("read-only file system")) =>
            {
                ToolError::new(
                    "io",
                    "Read-only file system. Inspect the destination before retrying.",
                )
            }
            (403, _) => ToolError::new("permission_denied", "Guest denied the upload"),
            // GNU tar reports a partial write with a successful short byte
            // count instead of ENOSPC. Do not claim the exact cause.
            (400, Some("invalid_archive"))
                if body["error"]["message"]
                    .as_str()
                    .is_some_and(|s| s.to_ascii_lowercase().contains("wrote only ")) =>
            {
                ToolError::new(
                    "io",
                    "Guest tar wrote only part of a file. Check free space and quota.",
                )
            }
            (400, Some("invalid_archive")) => {
                ToolError::new("protocol", "Guest refused an invalid archive.")
            }
            (507, _) => ToolError::new(
                "io",
                "No space left on the guest. Inspect the destination before retrying.",
            ),
            _ => unknown(),
        })
    }

    async fn do_download(&self, a: DownloadArgs) -> Out {
        let local = self.local_path(&a.local_dir)?;
        let t = self.target().await?;
        let stage = crate::download::Download::stage(&local)?;
        let (r, declared) = beyond_sandbox::bulk::download_staged(
            t.sandbox.raw().as_ref(),
            &a.remote_path,
            stage.path(),
        )
        .await?;
        tokio::task::spawn_blocking(move || stage.commit(&declared))
            .await
            .map_err(|_| {
                ToolError::new("io", "Inspect the local destination before retrying.")
            })??;
        Ok(transfer(r))
    }

    async fn do_job_start(&self, a: JobStartArgs) -> Out {
        let scope = self.scope(a.scope.as_deref())?;
        let name = a.name.into_inner().map(|n| job_name(&n)).transpose()?;
        let key = a.idempotency_key.into_inner();
        // The guest includes the ID in request equality. Derive it solely from
        // the key so that a changed command still reaches the guest as a conflict.
        let id = match (a.id.as_deref(), key.as_deref()) {
            (Some(s), _) => job_id(s)?,
            (None, Some(key)) => {
                use sha2::{Digest, Sha256};
                job_id(&hex::encode(Sha256::digest(key.as_bytes())))?
            }
            (None, None) => JobId::fresh(),
        };
        let spec = JobSpec {
            program: "sh".to_string(),
            args: vec!["-c".to_string(), a.command],
            cwd: a.cwd.into_inner(),
            label: a.label.unwrap_or_default(),
            env: a.env.into_inner().unwrap_or_default().into_iter().collect(),
            stdin_open: a.stdin_open.unwrap_or(false),
            pty: None,
            idempotency_key: key,
        };
        let t = self.target().await?;
        if let Some(name) = name {
            return Self::start_named(&t, &scope, &id, &name, &spec).await;
        }
        let st = t.sandbox.jobs()?.start_kept(&scope, &id, &spec).await?;
        Ok(json!({ "id": id.as_str(), "scope": scope.name(), "pgid": st.pgid, "mark": st.mark }))
    }

    /// A kept start of a named job: one request, no retry (the answer is the job's `mark` and `run`, and a
    /// request whose answer was lost is the caller's to check with `job_list`).
    async fn start_named(
        t: &Target,
        scope: &JobScope,
        id: &JobId,
        name: &str,
        spec: &JobSpec,
    ) -> Out {
        let mut job = json!({
            "op": "start", "scope": scope.name(), "id": id.as_str(), "hold": false,
            "label": spec.label, "stdin_open": spec.stdin_open, "name": name,
        });
        if let Some(k) = &spec.idempotency_key {
            job["idempotency_key"] = json!(k);
        }
        let resp = t
            .http
            .send_env(
                &spec.program,
                &spec.args,
                spec.cwd.as_deref(),
                Duration::from_secs(30),
                None,
                false,
                Some(&job),
                &spec.env,
            )
            .await?;
        let (body, over) = t.http.read_capped(resp).await?;
        let said: Value = serde_json::from_slice(&body)
            .ok()
            .filter(|_| !over)
            .ok_or_else(|| ToolError::new("io", "unparseable answer to a named job start"))?;
        let (Some(pgid), Some(mark), Some(run)) = (
            said["started"].as_u64(),
            said["mark"].as_str(),
            said["run"].as_u64(),
        ) else {
            // An endpoint that predates names starts the job unnamed and says nothing of a run: it is
            // running, and `job_logs` would not read it under that name, so say so instead of answering success.
            return Err(ToolError::new(
                "unsupported",
                format!(
                    "the sandbox did not name the job: it predates named jobs; job {} runs unnamed",
                    id.as_str()
                ),
            ));
        };
        Ok(json!({
            "id": id.as_str(), "scope": scope.name(), "pgid": pgid, "mark": mark,
            "name": name, "run": run,
        }))
    }

    async fn do_job_logs(&self, a: JobLogsArgs) -> Out {
        use crate::logs::Collector;
        use beyond_sandbox::exec_endpoint::stream::{FrameReader, silence_limit};
        const DEFAULT_LINES: usize = 200;
        const MAX_LINES: usize = 1000;
        const MAX_FOLLOW: u64 = 120_000;
        let scope = self.scope(a.scope.as_deref())?;
        let stream = match a.stream.as_deref() {
            None | Some("both") => "both",
            Some("stdout") => "stdout",
            Some("stderr") => "stderr",
            Some(other) => {
                return Err(ToolError::invalid(format!(
                    "bad stream {other:?}: stdout, stderr or both"
                )));
            }
        };
        let limit = a.limit.map_or(DEFAULT_LINES, count).clamp(1, MAX_LINES);
        let follow = Duration::from_millis(a.follow_ms.unwrap_or(0).min(MAX_FOLLOW));
        let cursor = a.cursor.into_inner();
        let mut job = json!({
            "op": "logs", "scope": scope.name(), "stream": stream, "limit": limit,
        });
        if let Some(name) = a.name.into_inner() {
            job["names"] = json!([job_name(&name)?]);
        }
        if let Some(run) = a.run.into_inner() {
            job["run"] = json!(run);
        }
        if let Some(q) = a.query.into_inner() {
            job["query"] = json!(q);
        }
        if let Some(n) = a.context.into_inner() {
            job["context"] = json!(n);
        }
        if let Some(c) = &cursor {
            job["cursor"] = json!(c);
        }
        if !follow.is_zero() {
            job["follow"] = json!(true);
        }
        let t = self.target().await?;
        let resp = t
            .http
            .send_job(
                "true",
                &[],
                None,
                follow + Duration::from_secs(30),
                None,
                true,
                Some(&job),
            )
            .await?;
        let mut reader = FrameReader::new(resp);
        let mut got = Collector::new(cursor);
        let deadline = tokio::time::Instant::now() + follow;
        let mut interrupted = None;
        let mut cut_short = false;
        loop {
            let next = reader.next_line(silence_limit(None));
            let line = if follow.is_zero() {
                next.await
            } else {
                match tokio::time::timeout_at(deadline, next).await {
                    Ok(r) => r,
                    Err(_) => break,
                }
            };
            match line {
                Ok(Some(line)) => {
                    let frame = serde_json::from_slice::<Value>(&line)
                        .map_err(|e| format!("unparseable logs frame ({e})"))
                        .and_then(|f| got.push(f));
                    if let Err(e) = frame {
                        interrupted = Some(e);
                        break;
                    }
                    if got.full(READ_MAX) {
                        cut_short = true;
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    interrupted = Some(e);
                    break;
                }
            }
        }
        let page = got.finish();
        // A page the endpoint filled to `limit` has more.
        let more = cut_short || page.more || page.read >= limit;
        let mut out = page.into_result(scope.name(), more);
        // A broken answer is told, never swallowed: the cursor still resumes exactly where it was committed.
        if let Some(e) = interrupted {
            out["interrupted"] = json!(e);
        }
        Ok(out)
    }

    async fn do_job_list(&self, a: JobListArgs) -> Out {
        let scope = self.scope(a.scope.as_deref())?;
        let t = self.target().await?;
        // The convenience list returns only rows. Keep the omission count from
        // that same native response so a busy scope cannot race a second lookup.
        use beyond_sandbox::exec_endpoint::jobs_native::{NativeJobs, parse_list};
        let page = NativeJobs::over(&t.http)
            .call(json!({"op":"list", "scope":scope.name()}))
            .await?;
        let jobs = parse_list(&page)?;
        let more = match page.get("more") {
            None => 0,
            Some(n) => n
                .as_u64()
                .ok_or_else(|| ToolError::new("io", "invalid omitted job count"))?,
        };
        let jobs: Vec<Value> = jobs
            .iter()
            .map(|j| {
                let (state, code) = state_of(j.status);
                let mut entry = json!({
                    "id": j.id.as_str(), "mark": j.mark, "command": j.command, "args": j.args,
                    "output_start": j.output_start, "output_end": j.output_end, "state": state, "code": code, "kept": j.kept,
                    "num": j.num, "kind": j.kind, "seen": j.seen,
                    "started": j.started, "ended": j.ended, "label": j.label,
                });
                put_signal(&mut entry, j.signal);
                entry
            })
            .collect();
        Ok(json!({ "scope": scope.name(), "more": more, "jobs": jobs }))
    }

    async fn do_job_output(&self, a: JobOutputArgs) -> Out {
        // Older guests silently ignore marks on the raw read RPC. A marked
        // attachment identifies the run and streams bytes from the same job.
        if let Some(mark) = a.mark.as_deref() {
            if mark.is_empty() {
                return Err(ToolError::invalid("mark must name a run"));
            }
            return self
                .do_job_attach(
                    JobAttachArgs {
                        id: a.id,
                        scope: a.scope,
                        mark: a.mark,
                        offset: a.offset,
                        max: a.max,
                        encoding: a.encoding,
                        output: Opt(Some(true)),
                        timeout_ms: Opt(Some(250)),
                    },
                    true,
                )
                .await;
        }
        let scope = self.scope(a.scope.as_deref())?;
        let id = job_id(&a.id)?;
        let max = a.max.map_or(DEFAULT_READ_MAX, count);
        let t = self.target().await?;
        let c = t
            .sandbox
            .jobs()?
            .read(&scope, &id, a.offset.unwrap_or(0), max)
            .await?;
        let (state, code) = state_of(c.status);
        let (encoding, content, used) = payload(&c.data, a.encoding.as_deref())?;
        let mut out = json!({
            "id": id.as_str(),
            "state": state,
            "code": code,
            "encoding": encoding,
            "content": content,
            "offset": c.offset,
            "bytes": used,
            "next_offset": c.offset + used as u64,
            "end": c.end,
        });
        put_signal(&mut out, c.signal);
        put_stderr_ranges(&mut out, &c.stderr, c.offset, used);
        Ok(out)
    }

    async fn do_job_write(&self, a: JobWriteArgs) -> Out {
        let scope = self.scope(a.scope.as_deref())?;
        let id = job_id(&a.id)?;
        let data = match (a.content.into_inner(), a.content_base64.into_inner()) {
            (Some(_), Some(_)) => {
                return Err(ToolError::invalid(
                    "give content or content_base64, not both",
                ));
            }
            (Some(t), None) => t.into_bytes(),
            (None, Some(b)) => decode("content_base64", &b)?,
            (None, None) => Vec::new(),
        };
        let t = self.target().await?;
        let w = t
            .sandbox
            .jobs()?
            .write_stdin(
                &scope,
                &id,
                StdinWrite {
                    at: a.at.into_inner(),
                    data: &data,
                    eof: a.eof.unwrap_or(false),
                    fence: a.fence.into_inner(),
                    ..StdinWrite::default()
                },
            )
            .await
            .map_err(|e| {
                use std::io::ErrorKind::{BrokenPipe, InvalidInput, NotFound, TimedOut};
                match e.kind() {
                    NotFound => ToolError::new("not_found", e.to_string()),
                    BrokenPipe if matches!(JobError::of(&e), Some(JobError::StdinTaken { .. })) => {
                        ToolError::new("conflict", format!("{e}: leave out `at` to take it over"))
                    }
                    // A job without stdin is a condition of the job; a write over the limit (or a
                    // terminal's refusal of `eof`) is the caller's request.
                    InvalidInput if JobError::of(&e).is_none() => ToolError::invalid(e.to_string()),
                    BrokenPipe | TimedOut | InvalidInput => {
                        ToolError::new("conflict", e.to_string())
                    }
                    _ => ToolError::from(e),
                }
            })?;
        let mut out = json!({ "written": w.written, "closed": w.closed });
        if let Some(f) = w.fence {
            out["fence"] = json!(f);
        }
        Ok(out)
    }

    async fn do_job_signal(&self, a: JobSignalArgs) -> Out {
        let scope = self.scope(a.scope.as_deref())?;
        let ids = a
            .ids
            .iter()
            .map(|s| job_id(s))
            .collect::<Result<Vec<_>, _>>()?;
        if !beyond_sandbox::exec_endpoint::jobs::JOB_SIGNALS.contains(&a.signal.as_str()) {
            return Err(ToolError::invalid(format!(
                "unsupported signal {:?}; one of SIGHUP, SIGINT, SIGQUIT, SIGUSR1, SIGUSR2, SIGTERM, SIGKILL",
                a.signal
            )));
        }
        let t = self.target().await?;
        let sent = t.sandbox.jobs()?.signal(&scope, &ids, &a.signal).await?;
        let sent: Vec<&str> = sent.iter().map(JobId::as_str).collect();
        Ok(json!({ "sent": sent }))
    }

    async fn do_job_attach(&self, a: JobAttachArgs, poll: bool) -> Out {
        use beyond_sandbox::exec_endpoint::jobs::{JobEvent, Stream};
        let scope = self.scope(a.scope.as_deref())?;
        let id = job_id(&a.id)?;
        let a_mark = a.mark.into_inner();
        let output = a.output.into_inner().unwrap_or(true);
        let from = a.offset.into_inner().unwrap_or(0);
        let wait = Duration::from_millis(a.timeout_ms.into_inner().unwrap_or(30_000));
        let max = a.max.into_inner().map_or(DEFAULT_READ_MAX, count);
        #[derive(Default)]
        struct Heard {
            attached: Option<(String, u64)>,
            data: Vec<u8>,
            stderr: Vec<(u64, u64)>,
            at: u64,
            gap: u64,
        }
        let heard = std::sync::Mutex::new(Heard::default());
        // Enough output is a reason to answer: the caller attaches again from `next_offset`.
        let full = tokio::sync::Notify::new();
        let acknowledged = tokio::sync::Notify::new();
        let sink = |ev: JobEvent<'_>| {
            let mut h = heard.lock().unwrap_or_else(|e| e.into_inner());
            match ev {
                JobEvent::Attached { mark, from } => {
                    h.attached = Some((mark.to_string(), from));
                    acknowledged.notify_one();
                    h.at = from;
                }
                JobEvent::Output(b, st) => {
                    if st == Stream::Stderr {
                        let at = h.at;
                        h.stderr.push((at, b.len() as u64));
                    }
                    h.at += b.len() as u64;
                    h.data.extend_from_slice(b);
                    if h.data.len() >= max || (poll && !h.data.is_empty()) {
                        full.notify_one();
                    }
                }
                JobEvent::Gap(n) => {
                    h.at += n;
                    h.gap += n;
                }
                JobEvent::At(_)
                | JobEvent::Started(..)
                | JobEvent::ShellExit(_)
                | JobEvent::Ended(_) => {}
            }
        };
        let t = self.target().await?;
        let jobs = t.sandbox.jobs()?;
        // Dropping the call closes the stream; closing an attach never kills.
        let attach = jobs.follow_marked(
            &scope,
            &id,
            from,
            a_mark.as_deref(),
            output,
            false,
            None,
            &sink,
        );
        let end = tokio::select! {
            r = attach => Some(r.map_err(|e| match beyond_sandbox::exec_endpoint::jobs::JobError::of(&e) {
                Some(beyond_sandbox::exec_endpoint::jobs::JobError::Gone { .. }) => {
                    ToolError::new("not_found", e.to_string())
                }
                _ => ToolError::from(e),
            })?),
            () = full.notified() => None,
            // Short polls must allow the marked job to be identified first.
            // A missed acknowledgment tells us nothing about the job state.
            result = async {
                tokio::time::timeout(Duration::from_secs(10), acknowledged.notified()).await?;
                tokio::time::sleep(wait).await;
                Ok::<(), tokio::time::error::Elapsed>(())
            } => {
                result.map_err(|_| ToolError::new(
                    "timeout",
                    "No job acknowledgment within 10 seconds. Retry job_attach with the same id, mark and offset.",
                ))?;
                None
            },
        };
        let h = heard.into_inner().unwrap_or_else(|e| e.into_inner());
        let Some((mark, started)) = h.attached else {
            return Err(ToolError::new("protocol", "the attach was not answered"));
        };
        if a_mark.as_deref().is_some_and(|expected| expected != mark) {
            return Err(ToolError::new(
                "not_found",
                "The requested job run is unavailable.",
            ));
        }
        let (encoding, content, used) =
            payload(&h.data[..h.data.len().min(max)], a.encoding.as_deref())?;
        let first = h.at - h.data.len() as u64;
        // Exit and the final output frame can arrive together. An attach
        // caller stops reading at ended, so defer exit until the tail fits.
        let end = end.filter(|_| used == h.data.len());
        let mut out = json!({
            "id": id.as_str(), "mark": mark, "from": started,
            "state": if end.is_some() { "ended" } else { "running" },
            "code": end.map(|e| e.code()),
            "encoding": encoding, "content": content, "bytes": used,
            "next_offset": first + used as u64, "gap": h.gap,
        });
        put_signal(&mut out, end.and_then(|e| e.signal()));
        put_stderr_ranges(&mut out, &h.stderr, first, used);
        Ok(out)
    }

    async fn do_job_remove(&self, a: JobRemoveArgs) -> Out {
        let scope = self.scope(a.scope.as_deref())?;
        let ids = a
            .ids
            .iter()
            .map(|s| job_id(s))
            .collect::<Result<Vec<_>, _>>()?;
        let marks = a
            .marks
            .into_inner()
            .unwrap_or_default()
            .into_iter()
            .map(|(k, v)| Ok((job_id(&k)?, v)))
            .collect::<Result<Vec<_>, ToolError>>()?;
        let t = self.target().await?;
        let left = t.sandbox.jobs()?.remove(&scope, &ids, &marks).await?;
        let names = |v: &[JobId]| v.iter().map(|i| i.as_str().to_string()).collect::<Vec<_>>();
        Ok(json!({ "running": names(&left.running), "mismatch": names(&left.mismatch) }))
    }

    async fn do_job_kill(&self, a: JobKillArgs) -> Out {
        let scope = self.scope(a.scope.as_deref())?;
        let ids = a
            .ids
            .iter()
            .map(|s| job_id(s))
            .collect::<Result<Vec<_>, _>>()?;
        let t = self.target().await?;
        let survivors = t
            .sandbox
            .jobs()?
            .kill(&scope, &ids, a.remove.unwrap_or(false))
            .await?;
        let survivors: Vec<Value> = survivors
            .iter()
            .map(|(id, d)| json!({ "id": id.as_str(), "detail": d }))
            .collect();
        Ok(json!({ "survivors": survivors }))
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for SandboxMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .build(),
        )
        .with_server_info(rmcp::model::Implementation::new(
            "sandbox-mcp",
            env!("CARGO_PKG_VERSION"),
        ))
        .with_instructions(
            "Tools for one sandbox: exec, files (read_file, write_file, edit_file, list_dir, stat, \
             search, mkdir, remove_path), bulk copy between this machine and the sandbox (upload, download; only \
             when the server has a local root) and background jobs (job_start, job_list, job_output, job_attach, job_logs, job_remove, job_write, job_signal, job_kill). A failed \
             call returns isError with structuredContent.error.kind (not_found, permission_denied, \
             conflict, auth, transport, ...). The sandbox://capabilities resource says what the \
             sandbox supports.",
        )
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        // An unknown tool is a protocol error (-32602), not a tool result: the agent asked for
        // something this server does not have (MCP `server/tools`, "Error Handling").
        if !self.tool_router.has_route(&request.name) {
            return Err(ErrorData::invalid_params(
                format!("unknown tool: {}", request.name),
                None,
            ));
        }
        let tcc = rmcp::handler::server::tool::ToolCallContext::new(self, request, context);
        match self.tool_router.call(tcc).await {
            // Arguments that do not fit the schema are the agent's mistake to see and fix. rmcp
            // answers them with a bare error result (no structured content) or, for some shapes,
            // a protocol error; both become the same `invalid_request` result as every other failure.
            Ok(CallToolResponse::Complete(r))
                if r.is_error == Some(true) && r.structured_content.is_none() =>
            {
                let text = r
                    .content
                    .iter()
                    .filter_map(|c| c.as_text().map(|t| t.text.as_str()))
                    .collect::<Vec<_>>()
                    .join(" ");
                Ok(ToolError::invalid(text).into_result().into())
            }
            Err(e) if e.code == rmcp::model::ErrorCode::INVALID_PARAMS => {
                Ok(ToolError::invalid(e.message.to_string())
                    .into_result()
                    .into())
            }
            other => other,
        }
    }

    async fn list_resources(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        let resource = rmcp::model::Resource::new(CAPABILITIES_URI, "capabilities")
            .with_description(
                "What the connected sandbox has: search_engine, find_printf, read_window; or an error when it cannot be reached.",
            )
            .with_mime_type("application/json");
        Ok(ListResourcesResult {
            resources: vec![resource],
            ..Default::default()
        })
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        if request.uri != CAPABILITIES_URI {
            return Err(ErrorData::resource_not_found(
                format!("no resource {}", request.uri),
                None,
            ));
        }
        let body = match self.capabilities().await {
            Ok(v) => v,
            Err(e) => json!({ "error": { "kind": e.kind, "detail": e.detail } }),
        };
        Ok(ReadResourceResult::new(vec![
            ResourceContents::text(body.to_string(), CAPABILITIES_URI)
                .with_mime_type("application/json"),
        ])
        .into())
    }
}
