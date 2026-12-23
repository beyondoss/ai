//! Every point execd has. A name not here does not compile; a row nothing uses fails `tests/points.rs`.
//! The sweep of the simulation is generated from this table.

/// The words a point obeys besides `go` (and the wait before it, which is a hold).
pub const FAIL: u8 = 1;
/// `short <n>` and `torn <n>`: only `n` bytes are written.
pub const SHORT: u8 = 2;
pub const DIE: u8 = 4;
/// `set <value>`: a test's value for a limit or a choice.
pub const SET: u8 = 8;
pub const PANIC: u8 = 16;

#[cfg(debug_assertions)]
const STEP: u8 = DIE;
#[cfg(debug_assertions)]
const EFFECT: u8 = FAIL | DIE;
#[cfg(debug_assertions)]
const WRITE: u8 = FAIL | SHORT | DIE;

/// Whether the code at the point can give up its thread while held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    /// The thread is held. A request cannot be dropped here, as it cannot in the shipped binary.
    Blocking,
    /// The task waits, and can be dropped as at any other await.
    Async,
}

/// One point.
#[cfg_attr(not(debug_assertions), allow(dead_code))]
#[derive(Clone, Copy, Debug)]
pub struct Row {
    pub name: &'static str,
    pub words: u8,
    pub form: Form,
    pub place: &'static str,
}

macro_rules! points {
    ($($variant:ident $name:literal $words:ident $form:ident $place:literal;)*) => {
        /// A point, by the row of the table that names it.
        #[derive(Clone, Copy)]
        // Only a debug build reads which point it is.
        #[cfg_attr(not(debug_assertions), allow(dead_code))]
        pub(crate) enum At {
            $($variant,)*
        }

        /// The table. Empty in a release build, which has no points.
        #[cfg(debug_assertions)]
        pub const TABLE: &[Row] = &[
            $(Row { name: $name, words: $words, form: Form::$form, place: $place },)*
        ];
        #[cfg(not(debug_assertions))]
        pub const TABLE: &[Row] = &[];
    };
}

#[cfg(debug_assertions)]
const KNOB: u8 = SET;
#[cfg(debug_assertions)]
const PASS: u8 = FAIL | DIE | PANIC;

points! {
    StartReserved "start.reserved" STEP Blocking "jobs.rs: a start's row and claim are made, nothing else";
    StartBeforeSpawn "start.before_spawn" STEP Async "jobs.rs: the row and spool exist, the process does not";
    StartSpawned "start.spawned" STEP Blocking "jobs.rs: spawned, the group not yet saved";
    StartSupervised "start.supervised" STEP Blocking "jobs.rs: the supervisor and the output's tail are started, the answer not made";
    ReplayWait "start.replay_wait" STEP Async "jobs.rs: a replay waits for the start it replays to spawn";
    StartSaved "start.saved" STEP Blocking "jobs.rs: spawned and saved, no supervisor yet";
    StopAccepted "stop.accepted" STEP Async "jobs.rs: a stop is accepted, nothing signalled";
    StopSignalled "stop.signalled" STEP Async "jobs.rs: a stop's SIGTERM is sent";
    StopAnswer "stop.answer" STEP Async "jobs.rs: a kill's processes are gone, the answer not made";
    PatchAnswer "patch.answer" STEP Async "jobs.rs: a patch is applied, the answer not made";
    AttachLookup "attach.lookup" STEP Async "jobs.rs: an attach has looked its job up, not locked it";
    AttachDecided "attach.decided" STEP Async "jobs.rs: an attach has its offset and has registered its stream";
    EndGroupEmpty "end.group_empty" STEP Blocking "jobs.rs: the group is empty, the output not finished";
    EndOutputFinished "end.output_finished" STEP Blocking "jobs.rs: the output is read to its end, the end not announced";
    EndRelease "end.release" STEP Async "jobs.rs: the end is recorded, the group not let go";
    EndOutputSynced "end.output_synced" STEP Blocking "jobs.rs: an ended job's output is synced, its row not saved";
    EndSaved "end.saved" STEP Blocking "jobs.rs: an ended job's row is saved";
    OutputSyncBegin "output.sync.begin" STEP Blocking "jobs.rs: an ended job's output sync has not begun";
    TailBatch "tail.batch" STEP Blocking "jobs.rs: a batch has output to write";
    JournalBeforeRecord "journal.before_record" STEP Blocking "jobs.rs: a chunk is in the ring, not in the journal";
    JournalFlushed "journal.flushed" STEP Blocking "jobs.rs: the journal records a push that wrote a chunk; `who` is the pack";
    RingChunkWritten "ring.chunk.written" STEP Blocking "ring.rs: a chunk is in the pack; `who` is the pack";
    UploadStaged "upload.staged" STEP Async "rest/archive.rs: an upload is staged and checked, not committed";
    UploadJournaled "upload.journaled" STEP Async "rest/archive.rs: the apply's steps are journaled, none run";
    UploadApplyBegun "upload.apply_begun" STEP Async "rest/archive/journal.rs: an apply is about to run its steps";
    UploadStep "upload.step" STEP Async "rest/archive/journal.rs: before each run of steps";
    UploadFailed "upload.failed" STEP Async "rest/archive/journal.rs: a step failed, nothing retired";
    UploadStageRetired "upload.stage_retired" STEP Blocking "rest/archive/journal.rs: the stage is renamed away, the record there";
    UploadRetired "upload.retired" STEP Blocking "rest/archive/journal.rs: an upload is over";
    RetentionSaved "retention.saved" STEP Blocking "jobs.rs: the retention's ledger write is done, its unlinks not";
    LedgerFolding "ledger.folding" STEP Blocking "ledger.rs: a fold has renamed the table, not the log";
    LedgerSynced "ledger.synced" STEP Blocking "ledger.rs: the ledger's changes so far are on the disk";
    PathQueued "path.queued" STEP Async "rest/pathlock.rs: a change to files has asked for its path's lock";
    PathWaiting "path.waiting" STEP Async "rest/pathlock.rs: it has to wait for it";
    PathGranted "path.granted" STEP Async "rest/pathlock.rs: it has the lock";
    SearchVisit "search.visit" STEP Blocking "rest/fsops.rs: a walk has visited an entry";
    WallClock "wall.offset" KNOB Blocking "lib.rs: what the wall clock reads is this many ms from the machine's";
    KeeperStart "keeper.start" STEP Blocking "pipes.rs: the jobs' output keeper is about to start";
    RingBeforeWrite "ring.chunk.before_write" STEP Blocking "ring.rs: a chunk is about to be written; `who` is the ring's directory";
    RingBeforeRead "ring.chunk.before_read" STEP Blocking "ring.rs: a chunk on disk is about to be read";
    RecoverLoaded "recover.loaded" STEP Blocking "jobs.rs: the saved jobs are read";
    RecoverJob "recover.job" STEP Blocking "jobs.rs: one saved job is about to be recovered";
    RecoverSaved "recover.saved" STEP Blocking "jobs.rs: the recovered table is saved";
    BodyIdle "body.idle" KNOB Blocking "rest/files.rs: how long a body may make no progress, in ms";
    PeerIdle "peer.idle" KNOB Blocking "http.rs: how long a peer may take nothing of its answers, in ms";
    SearchBudget "search.budget" KNOB Blocking "rest/fsops.rs: `<bytes>:<entries>`, or `off`";
    LogsBudget "logs.budget" KNOB Blocking "jobs/logs/turn.rs: how long one answer of a log search reads, in ms";
    LogsWait "logs.wait" KNOB Blocking "jobs/logs/turn.rs: how long a log search waits for its turn, in ms";
    LogsPool "logs.pool" KNOB Blocking "jobs/logs/turn.rs: the bytes all log reads share to load output with";
    LogsChunk "logs.chunk" STEP Async "jobs/logs/scan.rs: a search holds the turn and is about to read on";
    LedgerForceFold "ledger.force_fold" KNOB Blocking "ledger.rs: fold at this write, whatever the log's size";
    UploadChunk "upload.chunk_steps" KNOB Blocking "rest/archive/journal.rs: how many apply steps a run takes";
    SyncShadow "sync.shadow" KNOB Blocking "fault.rs: where what each fsync made durable is copied";
    Fsync "fsync" EFFECT Blocking "every fsync";
    LedgerMkdir "ledger.mkdir" EFFECT Blocking "ledger.rs: the state directory";
    LedgerThread "ledger.thread" EFFECT Blocking "ledger.rs: the sync thread";
    LedgerSync "ledger.sync" PASS Blocking "ledger.rs: one pass of the sync thread";
    LedgerClaim "ledger.claim" EFFECT Blocking "ledger.rs: a keyed start's claim";
    LedgerCreate "ledger.create" EFFECT Blocking "ledger.rs: a file written aside";
    LedgerWrite "ledger.write" WRITE Blocking "ledger.rs: its bytes";
    LedgerRename "ledger.rename" EFFECT Blocking "ledger.rs: renamed over";
    LedgerUnlink "ledger.unlink" EFFECT Blocking "ledger.rs: a temporary removed";
    LedgerAppend "ledger.append" WRITE Blocking "ledger.rs: a record appended to the log";
    JournalRewrite "journal.rewrite" EFFECT Blocking "tail.rs: a job's journal written whole";
    JournalCreate "journal.create" EFFECT Blocking "tail.rs: a journal file made";
    JournalWrite "journal.write" WRITE Blocking "tail.rs: a journal's bytes";
    JournalRename "journal.rename" EFFECT Blocking "tail.rs: renamed over";
    JournalUnlink "journal.unlink" EFFECT Blocking "tail.rs: a temporary removed";
    JournalAppend "journal.append" WRITE Blocking "tail.rs: a record appended";
    TimesCreate "times.create" EFFECT Blocking "times.rs: a time index made";
    TimesWrite "times.write" WRITE Blocking "times.rs: its bytes, whole";
    TimesRename "times.rename" EFFECT Blocking "times.rs: renamed over";
    TimesUnlink "times.unlink" EFFECT Blocking "times.rs: a temporary removed, or an index the disk refused";
    TimesAppend "times.append" WRITE Blocking "times.rs: a record appended";
    SpoolMkdir "spool.mkdir" EFFECT Blocking "spool.rs: a directory of the spool";
    SpoolCreate "spool.create" EFFECT Blocking "spool.rs: a job's output file";
    SpoolRemove "spool.remove" EFFECT Blocking "spool.rs: a spool removed";
    SpoolProbe "spool.probe" EFFECT Blocking "spool.rs: the scratch file of the hole-punch probe";
    SpoolPunchProbe "spool.punch_probe" EFFECT Blocking "spool.rs: the probe's punch";
    SpoolRead "spool.read" PASS Blocking "tail.rs: one read of a job's output file";
    TailPunch "tail.punch" EFFECT Blocking "tail.rs: what was read returned to the filesystem";
    RingRead "ring.read" EFFECT Blocking "ring.rs: bytes of a chunk on disk read back";
    RingCreate "ring.create" EFFECT Blocking "spool.rs: a chunk file or the pack made";
    RingWrite "ring.write" WRITE Blocking "spool.rs: bytes of a chunk";
    RingUnlink "ring.unlink" EFFECT Blocking "ring.rs: a chunk file removed";
    RingTruncate "ring.truncate" EFFECT Blocking "ring.rs: the pack cut short";
    RingPunch "ring.punch" EFFECT Blocking "ring.rs: a chunk evicted";
    TreeUnlink "tree.unlink" EFFECT Blocking "rmtree.rs: one entry of a tree";
    CgroupMkdir "cgroup.mkdir" EFFECT Blocking "fence.rs: a cgroup made";
    CgroupRmdir "cgroup.rmdir" EFFECT Blocking "fence.rs: a cgroup removed";
    CgroupKill "cgroup.kill" EFFECT Blocking "fence.rs: everything in one killed";
    CgroupThread "cgroup.thread" EFFECT Blocking "fence.rs: the thread that waits to remove one";
    ProcSpawn "proc.spawn" EFFECT Blocking "proc.rs: a command or job";
    ProcSpawnOneshot "proc.spawn_oneshot" EFFECT Blocking "proc.rs: a one-shot into its cgroup";
    ProcThread "proc.thread" EFFECT Blocking "proc.rs: a blocking scan's thread";
    RunasSpawn "runas.spawn" EFFECT Blocking "runas.rs: the check of the switch";
    RunasExec "runas.exec" EFFECT Blocking "runas.rs: the helper becomes the command";
    KeeperSpawn "keeper.spawn" EFFECT Blocking "pipes.rs: the output keeper's process";
    KeeperThread "keeper.thread" EFFECT Blocking "pipes.rs: the keeper's loop on a thread";
    KeeperSocket "keeper.socket" EFFECT Blocking "pipes.rs: its socket made or removed";
    KeeperVerdict "keeper.verdict" EFFECT Blocking "pipes.rs: a job's verdict left";
    KeeperWrite "keeper.write" WRITE Blocking "pipes.rs: a job's output written";
    KeeperChown "keeper.chown" EFFECT Blocking "pipes.rs: a job's pipes given to its user";
    TermSpawn "term.spawn" EFFECT Blocking "term.rs: the terminal's session process";
    TermExec "term.exec" EFFECT Blocking "term.rs: the session becomes the program";
    TermSocket "term.socket" EFFECT Blocking "term.rs: its socket made or removed";
    TermStatus "term.status" EFFECT Blocking "term.rs: the shell's status left";
    TermOutput "term.output.write" WRITE Blocking "term.rs: the terminal's output written";
    TermInput "term.input.write" WRITE Blocking "term.rs: bytes typed into the terminal";
    TermTty "term.tty" EFFECT Blocking "term.rs: the terminal given to its user";
    TermFrame "term.frame" WRITE Blocking "term.rs: a frame from the keeper to execd";
    TermRequest "term.request.write" WRITE Async "term.rs: a frame from execd to the keeper";
    LaneThread "lane.thread" EFFECT Blocking "jobs.rs: a tail's own thread";
    LogCreate "log.create" EFFECT Blocking "log/write.rs: the one log's directory or a segment made";
    LogHeader "log.header" WRITE Blocking "log/write.rs: a segment's header";
    LogAppend "log.append" WRITE Blocking "log/write.rs: a record";
    LogUnlink "log.unlink" EFFECT Blocking "log/write.rs: an old segment deleted";
    LogLimit "log.limit" STEP Blocking "log/write.rs: a new limit reaches the writer";
    LogList "log.list" EFFECT Blocking "log/read.rs: a log listed";
    LogOpen "log.open" EFFECT Blocking "log/read.rs: a segment opened";
    LogRead "log.read" EFFECT Blocking "log/read.rs: a segment read";
    OutputThread "output.thread" EFFECT Blocking "jobs/output.rs: a thread for a job's output";
    OutputRemove "output.remove" EFFECT Blocking "jobs/output.rs: a job's file removed";
    SyncThread "sync.thread" EFFECT Blocking "durable.rs: one fsync's thread";
    FilesMkdir "files.mkdir" EFFECT Blocking "rest/fsops.rs: a missing parent";
    FilesRmdir "files.rmdir" EFFECT Blocking "rest/fsops.rs: a parent taken back";
    FilesCreate "files.create" EFFECT Blocking "rest/fsops.rs: the temporary file";
    FilesWrite "files.write" WRITE Blocking "rest/fsops.rs: its bytes";
    FilesOwner "files.owner" EFFECT Blocking "rest/fsops.rs: owner, mode, attributes";
    FilesRename "files.rename" EFFECT Blocking "rest/fsops.rs: the write becomes visible";
    FilesUnlink "files.unlink" EFFECT Blocking "rest/fsops.rs: an uncommitted temporary removed";
    FilesDelete "files.delete" EFFECT Blocking "rest/fsops.rs: a delete";
    UploadApply "upload.apply" EFFECT Blocking "rest/archive/journal.rs: a run of the apply's steps";
    UploadMkdir "upload.journal.mkdir" EFFECT Blocking "rest/archive/journal.rs: the journals' directory";
    UploadCreate "upload.journal.create" EFFECT Blocking "rest/archive/journal.rs: a record written aside";
    UploadWrite "upload.journal.write" WRITE Blocking "rest/archive/journal.rs: its bytes";
    UploadRename "upload.journal.rename" EFFECT Blocking "rest/archive/journal.rs: renamed over";
    UploadStageRename "upload.stage.rename" EFFECT Blocking "rest/archive/journal.rs: the stage retired";
    UploadStageRemove "upload.stage.remove" EFFECT Blocking "rest/archive/journal.rs: the stage removed";
    UploadRecordRemove "upload.record.remove" EFFECT Blocking "rest/archive/journal.rs: the record removed";
    UploadStageWrite "upload.stage.write" WRITE Async "rest/archive.rs: the archive handed to tar";
    HelperWrite "helper.write" WRITE Async "rest/files.rs: a body handed to the file helper";
    JobStdin "job.stdin.write" WRITE Async "jobs.rs: input handed to a job";
    ExecStdin "exec.stdin.write" WRITE Async "exec.rs: input handed to a command";
}
