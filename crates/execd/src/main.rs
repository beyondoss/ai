//! The `execd` binary: `EXECD_LISTEN=0.0.0.0:8080 execd`. It takes no arguments.

use std::os::fd::IntoRawFd as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::CommandExt as _;
use std::process::ExitCode;

mod config;

use config::Config;

/// The variable that carries the bearer across the re-exec that scrubs it from the environment: the
/// number of an inherited descriptor holding it.
const BEARER_FD: &str = "EXECD_BEARER_FD";

/// If the bearer was handed over in `EXECD_BEARER`, move it out of the environment. A process's
/// `/proc/<pid>/environ` keeps showing the environment it was *started* with whatever the process
/// later does to its variables, and a command that runs as execd's uid can read it. So the token is
/// written to a memfd and execd re-executes itself without the variable; the new image's environ
/// never held the token. The descriptor is read and closed at once ([`take_inherited_bearer`]).
///
/// `Ok` when there was nothing to move (this image is the one that listens). A memfd or exec that
/// fails is `Err`: serving would leave the token in environ, so the process must exit instead.
fn move_bearer_out_of_environ() -> Result<(), String> {
    let Ok(token) = std::env::var("EXECD_BEARER") else {
        return Ok(());
    };
    let stash = || -> Result<i32, String> {
        let fd = nix::sys::memfd::memfd_create(c"execd-bearer", nix::sys::memfd::MFdFlags::empty())
            .map_err(|e| format!("memfd_create: {e}"))?;
        nix::unistd::write(&fd, token.as_bytes()).map_err(|e| format!("write: {e}"))?;
        Ok(fd.into_raw_fd())
    };
    let fd = match stash() {
        Ok(fd) => fd,
        Err(e) => {
            return Err(format!(
                "cannot move the bearer out of the environment ({e})"
            ));
        }
    };
    let mut args = std::env::args_os();
    let mut cmd = std::process::Command::new("/proc/self/exe");
    if let Some(arg0) = args.next() {
        cmd.arg0(arg0);
    }
    let err = cmd
        .args(args)
        .env_remove("EXECD_BEARER")
        .env(BEARER_FD, fd.to_string())
        .exec();
    let _ = nix::unistd::close(fd);
    Err(format!(
        "cannot re-execute to scrub the bearer from the environment: {err}"
    ))
}

/// `mimalloc` is a build option for measuring against the platform's malloc (a static musl
/// binary's is slow under threads); see ARCHITECTURE.md "Memory".
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// `EXECD_WORKER_THREADS`: `1` (the default) is the single-threaded scheduler, `0` is one worker
/// per CPU, `N` is N workers. execd only moves bytes between sockets and pipes, so one thread
/// carries more than any sandbox asks of it, and a thread per CPU costs a stack and a heap each
/// (see ARCHITECTURE.md "Memory").
fn runtime(worker_threads: usize) -> std::io::Result<tokio::runtime::Runtime> {
    let mut b = match worker_threads {
        1 => tokio::runtime::Builder::new_current_thread(),
        0 => tokio::runtime::Builder::new_multi_thread(),
        n => {
            let mut b = tokio::runtime::Builder::new_multi_thread();
            b.worker_threads(n);
            b
        }
    };
    b.enable_all().build()
}

/// Raise the soft `RLIMIT_NOFILE` to the hard limit and say what it came to. A connection and a
/// stream each hold several descriptors (the socket, the spool files, the watches), and the 1024 a
/// shell usually hands over runs out at a few hundred streams. Idempotent: at the hard limit already
/// (or unlimited) nothing is set. A refusal leaves the inherited limit, which is what the process
/// had anyway; the new limit is inherited by the commands execd starts.
fn raise_open_file_limit(enabled: bool) -> Option<u64> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let Rlimit { current, maximum } = getrlimit(Resource::Nofile);
    let show = |l: Option<u64>| l.map_or_else(|| "unlimited".to_string(), |n| n.to_string());
    let raise = match (current, maximum) {
        (Some(soft), Some(hard)) => soft < hard,
        (Some(_), None) => true,
        (None, _) => false,
    };
    if !enabled || !raise {
        execd::log_info!("open file limit soft={} (unchanged)", show(current));
        return current;
    }
    match setrlimit(
        Resource::Nofile,
        Rlimit {
            current: maximum,
            maximum,
        },
    ) {
        Ok(()) => execd::log_info!(
            "open file limit raised soft={} -> {}",
            show(current),
            show(maximum)
        ),
        Err(e) => execd::log_warn!(
            "cannot raise the open file limit soft={} hard={}: {e}",
            show(current),
            show(maximum)
        ),
    }
    getrlimit(Resource::Nofile).current
}

/// The bearer a previous image of this process left in a descriptor, read and closed.
///
/// `Err` when a descriptor is named and gives no token: a bearer that was handed over must not
/// silently vanish.
fn take_inherited_bearer() -> Result<Option<String>, String> {
    let Some(named) = std::env::var_os(BEARER_FD) else {
        return Ok(None);
    };
    let fd: i32 = named
        .to_str()
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| format!("cannot read the bearer: {BEARER_FD} is not a descriptor"))?;
    let token = std::fs::read_to_string(format!("/proc/self/fd/{fd}"))
        .map_err(|e| format!("cannot read the bearer from descriptor {fd}: {e}"))?;
    let _ = nix::unistd::close(fd);
    Ok(Some(token))
}

/// What `EXECD_BEARER_FILE` / `EXECD_BEARER` hold, with trailing newlines trimmed. `Err` for a file
/// that is named but unreadable or empty: a bearer that was asked for must not silently vanish.
fn bearer(cli: &Config, inherited: Option<String>) -> Result<Option<String>, String> {
    let trim = |s: String| s.trim_end_matches(['\n', '\r']).to_string();
    if let Some(path) = &cli.bearer_file {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read the bearer file {}: {e}", path.display()))?;
        let token = trim(text);
        if token.is_empty() {
            return Err(format!("the bearer file {} is empty", path.display()));
        }
        if let Ok(meta) = std::fs::metadata(path)
            && meta.permissions().mode() & 0o077 != 0
        {
            execd::log_warn!(
                "the bearer file {} is readable by others (mode {:o}): chmod 600 it",
                path.display(),
                meta.permissions().mode() & 0o777
            );
        }
        return Ok(Some(token));
    }
    let raw = inherited.or_else(|| std::env::var("EXECD_BEARER").ok());
    Ok(raw.map(trim).filter(|s| !s.is_empty()))
}

fn main() -> ExitCode {
    // First, before anything is parsed or started: as the switch helper this process becomes a
    // command (see `execd::RunAs`).
    if let Some(code) = execd::helper_main() {
        return code;
    }
    // Configuration is the environment alone: any argument is a mistake, and the usage says so.
    if std::env::args_os().nth(1).is_some() {
        eprint!("{}", config::USAGE);
        return ExitCode::from(2);
    }
    // A setting that is not text would read as unset: no bearer, or commands left running as root.
    if let Some((name, _)) = std::env::vars_os()
        .find(|(k, v)| k.to_str().is_some_and(|k| k.starts_with("EXECD_")) && v.to_str().is_none())
    {
        eprintln!(
            "execd: cannot read the bearer or a setting: {} is not UTF-8",
            name.to_string_lossy()
        );
        return ExitCode::from(2);
    }
    let cli = match config::parse(|k| std::env::var(k).ok()) {
        Ok(cli) => cli,
        Err(e) => {
            eprintln!("execd: {e}");
            return ExitCode::from(2);
        }
    };
    if let Err(e) = move_bearer_out_of_environ() {
        eprintln!("execd: {e}");
        return ExitCode::FAILURE;
    }
    let inherited = match take_inherited_bearer() {
        Ok(inherited) => inherited,
        Err(e) => {
            eprintln!("execd: {e}");
            return ExitCode::FAILURE;
        }
    };
    execd::log::set_level(cli.log_level);
    // Before any other thread: the handoff reads and removes its variables.
    let supervised = match cli.handoff_socket.as_ref().map(execd::Supervised::detect) {
        None => None,
        Some(Ok(s)) => Some(s),
        Some(Err(e)) => {
            eprintln!("execd: {e}");
            return ExitCode::FAILURE;
        }
    };
    let soft_nofile = raise_open_file_limit(cli.raise_nofile);
    let runtime = match runtime(cli.worker_threads) {
        Ok(r) => r,
        Err(e) => {
            execd::log_error!("execd failed: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(cli, inherited, soft_nofile, supervised)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            execd::log_error!("execd failed: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Whether every address `listen` names is loopback.
async fn listens_on_loopback(listen: &str) -> std::io::Result<bool> {
    let mut any = false;
    for addr in tokio::net::lookup_host(listen).await? {
        if !addr.ip().to_canonical().is_loopback() {
            return Ok(false);
        }
        any = true;
    }
    Ok(any)
}

async fn run(
    cli: Config,
    inherited: Option<String>,
    soft_nofile: Option<u64>,
    supervised: Option<execd::Supervised>,
) -> Result<(), Box<dyn std::error::Error>> {
    let bearer = bearer(&cli, inherited)?;
    let root = match &cli.root {
        Some(r) => r.clone(),
        None => std::env::current_dir()?,
    };
    // Fail closed: no bearer means anyone who can connect runs code, so that is allowed only where
    // "anyone who can connect" is this host, or when the operator said so out loud.
    if bearer.is_none() && !cli.insecure_no_auth && !listens_on_loopback(&cli.listen).await? {
        return Err(format!(
            "refusing to start: no bearer is configured and {} is not a loopback address, so \
             anyone who can reach it could run commands. Set EXECD_BEARER_FILE (or EXECD_BEARER), \
             listen on 127.0.0.1, or set EXECD_INSECURE_NO_AUTH=1 to run open on purpose",
            cli.listen
        )
        .into());
    }
    let mut home = cli.home.clone();
    let run_as = match &cli.run_as {
        None => None,
        Some(spec) => {
            let resolved = execd::RunAs::resolve(spec)?;
            if let Some(warning) = resolved.run_as.check(&root)? {
                execd::log_warn!("{warning}");
            }
            home = home.or(resolved.home);
            Some(resolved.run_as)
        }
    };
    // Orphans reparent to execd and are reaped here, so a PID 1 (a container, E2B) never fills the
    // sandbox with zombies, and a zombie never counts as a live member of a group.
    if let Err(e) = execd::become_subreaper() {
        execd::log_warn!("cannot become a subreaper; orphans go to the host's init: {e}");
    }

    let mut opts = execd::Options::new(root);
    opts.home = home;
    opts.max_response_bytes = cli.max_response_bytes;
    opts.jobs_dir = cli.jobs_dir.clone();
    opts.state_dir = cli.state_dir.clone();
    opts.cgroup_parent = cli.cgroup_parent.clone();
    opts.terminals_max = cli.terminals_max;
    opts.retention = cli.retention;
    opts.max_in_flight = match cli.max_streams {
        None => execd::stream_limit(soft_nofile),
        Some(0) => None,
        Some(n) => Some(n),
    };
    opts.shed_when_out_of_fds = cli.shed_when_out_of_fds;
    match opts.max_in_flight {
        Some(n) => execd::log_info!("at most {n} requests in flight, then 503"),
        None => execd::log_info!("no cap on requests in flight"),
    }
    let secured = bearer.is_some();
    opts.bearer = bearer;
    opts.insecure_no_auth = cli.insecure_no_auth;
    opts.idle_timeout = cli.idle_timeout;
    let switched = run_as.is_some();
    opts.run_as = run_as;

    let mut server = match supervised {
        None => execd::serve(tokio::net::TcpListener::bind(&cli.listen).await?, opts)?,
        Some(s) => s.serve(opts, || std::net::TcpListener::bind(&cli.listen))?,
    };
    execd::log_info!(
        "execd {} listening listen={} bearer={secured} run_as={switched}",
        env!("CARGO_PKG_VERSION"),
        server.local_addr()
    );
    // Off the serving path: it reads the whole of the jobs directory's parent (39 ms for a /tmp of
    // 9,500 entries), and a client that finds the port open expects the server to be ready.
    let jobs_dir = cli.jobs_dir.clone();
    // A thread of its own that ends with the scan, not the runtime's blocking pool, which keeps its
    // thread for 10 s after.
    if let Err(e) = std::thread::Builder::new()
        .name("stale-jobs".into())
        .spawn(move || {
            execd::remove_stale_jobs_dirs(jobs_dir.as_deref());
            // The signal that the scan is over: its thread is on the way out and is not part of an
            // idle execd (the tests' baseline waits for this line).
            execd::log_info!("stale jobs directories scanned");
        })
    {
        execd::log_warn!("cannot start the stale jobs directory scan: {e}");
    }
    if !secured {
        execd::log_warn!(
            "NO BEARER CONFIGURED: anyone who can reach {} can run commands in this sandbox. \
             Set EXECD_BEARER_FILE (or EXECD_BEARER) to require one.",
            server.local_addr()
        );
    }

    let stop = tokio::select! {
        stop = wait_for_signal() => stop,
        // A successor has the jobs now: stop as a restart does, and be gone, which it waits for.
        taken = server.superseded() => {
            taken?;
            execd::log_info!("a successor has taken over");
            execd::job_kernel::Stop::Hup
        }
    };
    let killed = match stop {
        execd::job_kernel::Stop::Term => server.shutdown().await,
        execd::job_kernel::Stop::Hup => server.restart().await,
    };
    execd::log_info!("execd stopped killed_groups={killed}");
    Ok(())
}

/// Wait for the signal that stops execd: `SIGTERM` or `SIGINT` stop it (every job ends), `SIGHUP`
/// restarts it (ledgered jobs run on for the next execd). The workload's own `SIGHUP` disposition is
/// untouched: commands still get the default (`proc::release_signals`).
async fn wait_for_signal() -> execd::job_kernel::Stop {
    use execd::job_kernel::Stop;
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut term), Ok(mut int), Ok(mut hup)) = (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
        signal(SignalKind::hangup()),
    ) else {
        // No signal handling to wait on: serve until killed.
        std::future::pending::<()>().await;
        return Stop::Term;
    };
    tokio::select! {
        _ = term.recv() => { execd::log_info!("SIGTERM"); Stop::Term }
        _ = int.recv() => { execd::log_info!("SIGINT"); Stop::Term }
        _ = hup.recv() => { execd::log_info!("SIGHUP"); Stop::Hup }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::listens_on_loopback;

    #[tokio::test]
    async fn only_loopback_addresses_count_as_loopback() {
        for yes in [
            "127.0.0.1:80",
            "127.9.9.9:80",
            "[::1]:80",
            "[::ffff:127.0.0.1]:80",
        ] {
            assert!(listens_on_loopback(yes).await.unwrap(), "{yes}");
        }
        for no in [
            "0.0.0.0:80",
            "[::]:80",
            "10.0.0.5:80",
            "192.168.1.1:80",
            "[::ffff:10.0.0.1]:80",
        ] {
            assert!(!listens_on_loopback(no).await.unwrap(), "{no}");
        }
        assert!(listens_on_loopback("not an address").await.is_err());
    }
}
