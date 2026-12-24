//! Building a plan: what an operation needs before it can be asked for, and what a director must do
//! after something goes wrong for the history to show it.
//!
//! A plan is built in three parts. **Setup** is one chain, each step after the last. The **calls
//! under test** wait for the end of setup and, among themselves, only for a request to be sent or a
//! point to be reached, so that a held one never holds up another's release. The **aftermath** releases
//! and restarts, ends the commands and reads back what the plan changed.

use std::collections::BTreeSet;

use crate::history::{Fault, Op, PointFault};
use crate::ops::OpKind;
use crate::plan::{Act, After, ClientFault, JobFault, Plan, Step, Thing};
use crate::sweep::Then;

/// The client of setup and of the reads afterwards.
pub(crate) const SETUP: u32 = 0;
pub(crate) const SCOPE: &str = "a";
/// Longer than the retire lease a director asks for.
pub(crate) const PAUSE_MS: u64 = 2_000;
pub(crate) const CLOCK_STEP_SECS: i64 = 3_600;

#[derive(Clone, Debug)]
pub(crate) struct Job {
    pub run: String,
    /// The step that starts it.
    pub start: u32,
}

#[derive(Default)]
pub(crate) struct Build {
    steps: Vec<Step>,
    /// The end of the setup chain.
    ready: Option<u32>,
    runs: u32,
    values: u32,
    pub jobs: Vec<Job>,
    /// The paths changed, to be read back.
    pub paths: BTreeSet<String>,
    /// The calls under test, with their client.
    pub calls: Vec<(u32, u32)>,
    /// Release, restart and leave steps: the aftermath waits for them.
    pub upsets: Vec<u32>,
    /// Starts whose command cannot end while the plan's fault stays: calm ends them, no step does.
    unending: BTreeSet<u32>,
}

impl Build {
    pub fn push(&mut self, after: Vec<After>, act: Act) -> u32 {
        let id = self.steps.len() as u32 + 1;
        self.steps.push(Step { id, after, act });
        id
    }

    fn after_setup(&self) -> Vec<After> {
        self.ready.map(After::Done).into_iter().collect()
    }

    /// One more link of the setup chain.
    pub fn setup(&mut self, act: Act) -> u32 {
        let id = self.push(self.after_setup(), act);
        self.ready = Some(id);
        id
    }

    fn setup_call(&mut self, op: Op) -> u32 {
        self.setup(Act::Call {
            client: SETUP,
            scope: SCOPE.into(),
            op,
        })
    }

    /// A call under test, after setup and whatever else `after` says.
    pub fn call(&mut self, client: u32, after: Vec<After>, op: Op) -> u32 {
        self.call_in(SCOPE, client, after, op)
    }

    pub fn call_in(&mut self, scope: &str, client: u32, after: Vec<After>, op: Op) -> u32 {
        let mut all = self.after_setup();
        all.extend(after);
        let id = self.push(
            all,
            Act::Call {
                client,
                scope: scope.into(),
                op,
            },
        );
        self.calls.push((id, client));
        id
    }

    pub fn value(&mut self) -> String {
        self.values += 1;
        // Ended, so that no value holds another.
        format!("v{};", self.values)
    }

    pub fn run(&mut self) -> String {
        self.runs += 1;
        format!("r{}", self.runs)
    }

    pub fn start_op(&mut self, run: &str, key: bool, pty: bool) -> Op {
        Op::Start {
            job: format!("j-{run}"),
            run: run.into(),
            key: key.then(|| format!("k-{run}")),
            pty,
            overflow: false,
        }
    }

    /// A start whose command writes past its share ([`Op::Start`]'s `overflow`).
    pub fn overflow_op(&mut self, run: &str) -> Op {
        let mut op = self.start_op(run, false, false);
        if let Op::Start { overflow, .. } = &mut op {
            *overflow = true;
        }
        op
    }

    /// A job started in setup, running until the plan ends it.
    pub fn job(&mut self, pty: bool, does: Option<JobFault>) -> Job {
        let run = self.run();
        let op = self.start_op(&run, false, pty);
        let start = self.setup_call(op);
        if let Some(does) = does {
            self.setup(Act::Job { step: start, does });
        }
        let job = Job { run, start };
        self.jobs.push(job.clone());
        job
    }

    /// A job that has written its output and ended.
    pub fn ended_job(&mut self) -> Job {
        let job = self.job(false, None);
        self.setup(Act::Finish { step: job.start });
        job
    }

    /// [`Self::ended_job`] that wrote more than execd keeps in memory: the start of its output is read from disk.
    pub fn flooded_job(&mut self) -> Job {
        let job = self.job(false, Some(JobFault::Floods));
        self.setup(Act::Finish { step: job.start });
        job
    }

    pub fn file(&mut self, path: &str) -> String {
        let value = self.value();
        self.setup_call(Op::Write {
            path: path.into(),
            value: value.clone(),
            over: None,
        });
        self.paths.insert(path.into());
        value
    }

    pub fn place(&mut self, path: &str, what: Thing) {
        self.setup(Act::Place {
            path: path.into(),
            what,
        });
    }

    /// Read `run`'s output once, so that execd holds the segment of its log.
    pub fn read_output(&mut self, run: &str) {
        self.setup_call(Op::Output {
            run: run.into(),
            from: 0,
        });
    }

    pub fn retired(&mut self) {
        self.setup_call(Op::Retire);
    }

    /// Set up what `kind` needs, and give the operation.
    pub fn op(&mut self, kind: OpKind) -> Op {
        use OpKind as K;
        match kind {
            K::Exec | K::ExecStream => Op::Exec {
                run: self.run(),
                stream: kind == K::ExecStream,
            },
            K::Start | K::StartKeyed => {
                let run = self.run();
                self.start_op(&run, kind == K::StartKeyed, false)
            }
            K::StartOverflow => {
                let run = self.run();
                self.overflow_op(&run)
            }
            // A job that dies of SIGTERM never reaches the stop's SIGKILL.
            K::Stop | K::StopRemove => Op::Stop {
                run: self.job(false, Some(JobFault::IgnoresSigterm)).run,
                remove: kind == K::StopRemove,
            },
            K::Remove => Op::Remove {
                run: self.ended_job().run,
            },
            K::Wipe => {
                self.job(false, None);
                Op::Wipe
            }
            K::Keep => Op::Keep {
                run: self.job(false, None).run,
                notify: true,
            },
            K::Seen => Op::Seen {
                run: self.job(false, None).run,
                offset: 0,
            },
            K::List => {
                self.job(false, None);
                Op::List
            }
            K::Get => Op::Get {
                run: self.job(false, None).run,
            },
            K::Input => Op::Input {
                run: self.job(false, None).run,
                data: self.value(),
            },
            K::CloseInput => Op::CloseInput {
                run: self.job(false, None).run,
            },
            K::Signal => Op::Signal {
                run: self.job(false, None).run,
                signal: "SIGKILL".into(),
            },
            K::Resize => Op::Resize {
                run: self.job(true, None).run,
                cols: 100,
                rows: 40,
            },
            K::Output => Op::Output {
                run: self.flooded_job().run,
                from: 0,
            },
            K::Attach => Op::Attach {
                run: self.job(false, None).run,
                from: 0,
            },
            K::Logs => {
                self.flooded_job();
                // And two still writing: a reader reads one to where it is while the other has more to read.
                self.job(false, None);
                self.job(false, None);
                // A query every line matches: a search's way through the output, and every line is still owed.
                Op::Logs {
                    tail: None,
                    query: Some("*".into()),
                    from: None,
                    limit: None,
                    before: None,
                    follow_ms: None,
                }
            }
            K::Write => {
                self.file("d/f");
                let value = self.value();
                Op::Write {
                    path: "d/f".into(),
                    value,
                    over: None,
                }
            }
            K::Delete => {
                self.file("d/f");
                Op::Delete { path: "d/f".into() }
            }
            K::Upload => {
                self.file("d/f");
                let files = vec![("d/f".into(), self.value()), ("d/g".into(), self.value())];
                self.paths.insert("d/g".into());
                Op::Upload { files }
            }
            K::Read => {
                self.file("d/f");
                Op::Read { path: "d/f".into() }
            }
            K::Stat => {
                self.file("d/f");
                Op::Stat { path: "d/f".into() }
            }
            K::ListDir => {
                self.file("d/f");
                Op::ListDir { path: "d".into() }
            }
            K::Search => {
                let query = self.file("d/f");
                Op::Search {
                    path: "d".into(),
                    query,
                }
            }
            K::ReadArchive => {
                self.file("d/f");
                Op::ReadArchive { path: "d".into() }
            }
            K::Retire => Op::Retire,
            K::Commit => {
                self.retired();
                Op::Commit
            }
            K::Reopen => {
                self.retired();
                Op::Reopen
            }
        }
    }

    /// One fault at one point of `call`. A held point is released once `bystander`'s request has been
    /// sent; a death is followed by a restart.
    pub fn inject(&mut self, call: u32, point: &str, fault: PointFault) {
        self.push(
            Vec::new(),
            Act::Inject {
                step: call,
                point: point.into(),
                fault,
            },
        );
        if fault == PointFault::Die {
            let reached = After::Reached {
                point: point.into(),
                step: call,
            };
            self.restart(vec![reached]);
        }
    }

    /// Let go of `call` at `point`, once it is there and `others` have been sent.
    pub fn release(&mut self, call: u32, point: &str, others: &[u32]) {
        let at = After::Reached {
            point: point.into(),
            step: call,
        };
        self.release_at(call, point, at, others);
    }

    /// [`Self::release`], with what says `call` is at the point.
    pub fn release_at(&mut self, call: u32, point: &str, at: After, others: &[u32]) {
        let mut after = vec![at];
        after.extend(others.iter().map(|o| After::Sent(*o)));
        let id = self.push(
            after,
            Act::Release {
                step: call,
                point: point.into(),
            },
        );
        self.upsets.push(id);
    }

    /// While `call` is held at `point`, end the commands still running one after another, each seen over by an
    /// attach before the next, and only then let go: what the call has read of one is stale, and what it reads
    /// of a later one is newer than all the first wrote.
    pub fn end_in_turn(&mut self, call: u32, point: &str) {
        let running: Vec<Job> = self
            .jobs
            .iter()
            .filter(|j| {
                !self
                    .steps
                    .iter()
                    .any(|s| s.act == Act::Finish { step: j.start })
            })
            .cloned()
            .collect();
        let mut over = vec![After::Reached {
            point: point.into(),
            step: call,
        }];
        for (n, job) in running.iter().enumerate() {
            let op = Op::Attach {
                run: job.run.clone(),
                from: 0,
            };
            let attach = self.call(3 + n as u32, over.clone(), op);
            let finish = self.push(vec![After::Sent(attach)], Act::Finish { step: job.start });
            over = vec![After::Done(finish), After::Done(attach)];
        }
        let release = Act::Release {
            step: call,
            point: point.into(),
        };
        let id = self.push(over, release);
        self.upsets.push(id);
    }

    pub fn restart(&mut self, after: Vec<After>) {
        let id = self.push(after, Act::Fault(Fault::RestartExecd));
        self.upsets.push(id);
    }

    /// A fault from outside once `call` is sent. A death is followed by a restart.
    pub fn outside(&mut self, call: u32, fault: Fault) {
        // A clock step takes no time: one while a request is on its way is one before it began, so it
        // comes once the request is answered, where that does not wait for the command.
        let answered = matches!(fault, Fault::StepClock { .. })
            && matches!(&self.steps[call as usize - 1].act, Act::Call { op, .. } if !op.lasts());
        let when = if answered {
            After::Done(call)
        } else {
            After::Sent(call)
        };
        self.down(vec![when], fault);
    }

    fn down(&mut self, after: Vec<After>, fault: Fault) {
        let down = fault.ends_execd();
        let id = self.push(after, Act::Fault(fault));
        self.upsets.push(id);
        if down {
            self.restart(vec![After::Done(id)]);
        }
    }

    /// Once `call` is over, end execd as `then` says and start it again. A command the call started,
    /// or waits for, is ended first: it has then written all it will, past every point of its output.
    /// `writes`: the fault is at output its command writes, so that command is ended too.
    pub fn after_the_call(&mut self, call: u32, then: Then, writes: bool) {
        let Some(Act::Call { op, .. }) = self.steps.get(call as usize - 1).map(|s| &s.act) else {
            return;
        };
        let (lasts, starts) = (op.lasts(), op.starts());
        let command = if starts {
            Some(call)
        } else {
            let run = op.run().filter(|_| lasts || writes);
            run.and_then(|r| self.jobs.iter().find(|j| j.run == r))
                .map(|j| j.start)
        };
        let mut after = vec![After::Done(call)];
        if let Some(start) = command {
            // A call that lasts is over only when its command is.
            let wait = if lasts {
                After::Sent(call)
            } else {
                After::Done(call)
            };
            let finish = self.push(vec![wait], Act::Finish { step: start });
            after.push(After::Done(finish));
        }
        self.down(after, then.fault());
    }

    /// The command `call` starts writes into a disk that goes on refusing: it cannot end before
    /// calm, so no step asks it to or waits for it.
    pub fn never_ends_before_calm(&mut self, call: u32) {
        self.unending.insert(call);
    }

    /// End execd as `then` says while the disk still refuses `call`'s output at `point`, once the
    /// calls under test are answered.
    pub fn while_refused(&mut self, call: u32, point: &str, then: Then) {
        let mut after: Vec<After> = self.calls.iter().map(|(c, _)| After::Done(*c)).collect();
        after.push(After::Struck {
            point: point.into(),
            step: call,
        });
        self.down(after, then.fault());
    }

    /// End the command the run `call` names, once `call` is sent.
    pub fn finish_once_sent(&mut self, call: u32) {
        let Some(Act::Call { op, .. }) = self.steps.get(call as usize - 1).map(|s| &s.act) else {
            return;
        };
        let start = op
            .run()
            .and_then(|r| self.jobs.iter().find(|j| j.run == r))
            .map(|j| j.start);
        if let Some(step) = start {
            self.push(vec![After::Sent(call)], Act::Finish { step });
        }
    }

    pub fn leave(&mut self, call: u32, client: u32) {
        let id = self.push(vec![After::Sent(call)], Act::Leave { client });
        self.upsets.push(id);
    }

    pub fn client(&mut self, client: u32, does: ClientFault) {
        self.setup(Act::Client { client, does });
    }

    /// The command `call` starts does `does`.
    pub fn job_does(&mut self, call: u32, does: JobFault) {
        self.push(Vec::new(), Act::Job { step: call, does });
    }

    fn stalled(&self, client: u32) -> bool {
        self.steps.iter().any(|s| {
            matches!(s.act, Act::Client { client: c, does } if c == client && does != ClientFault::ReadsSlowly)
        })
    }

    /// The plan as built so far.
    pub fn clone_plan(&self) -> Plan {
        Plan::new(0, self.steps.clone())
    }

    /// End the command `start` once execd has been killed, and before it is restarted.
    pub fn end_while_down(&mut self, start: u32) {
        let Some(kill) = self
            .steps
            .iter()
            .position(|s| matches!(&s.act, Act::Fault(f) if f.ends_execd()))
        else {
            return;
        };
        let killed = self.steps[kill].id;
        // The restart right after the kill waits for the command's end.
        let Some(restart) = self.steps.iter().position(|s| {
            s.act == Act::Fault(Fault::RestartExecd) && s.after.contains(&After::Done(killed))
        }) else {
            return;
        };
        let restart = self.steps.remove(restart);
        self.upsets.retain(|u| *u != restart.id);
        // Ids are places.
        self.renumber();
        let finish = self.push(vec![After::Done(killed)], Act::Finish { step: start });
        self.restart(vec![After::Done(finish)]);
    }

    /// Ids back to places, after a step was taken out.
    fn renumber(&mut self) {
        let new: std::collections::BTreeMap<u32, u32> =
            self.steps.iter().zip(1..).map(|(s, n)| (s.id, n)).collect();
        let to = |id: &mut u32| *id = new.get(id).copied().unwrap_or(*id);
        for s in &mut self.steps {
            to(&mut s.id);
            for a in &mut s.after {
                match a {
                    After::Sent(x)
                    | After::Done(x)
                    | After::Reached { step: x, .. }
                    | After::Struck { step: x, .. } => to(x),
                }
            }
            match &mut s.act {
                Act::Inject { step, .. }
                | Act::Release { step, .. }
                | Act::Job { step, .. }
                | Act::Finish { step } => to(step),
                _ => {}
            }
        }
        for u in &mut self.upsets {
            to(u);
        }
        self.unending = std::mem::take(&mut self.unending)
            .into_iter()
            .map(|mut c| {
                to(&mut c);
                c
            })
            .collect();
        for (c, _) in &mut self.calls {
            to(c);
        }
        for j in &mut self.jobs {
            to(&mut j.start);
        }
        if let Some(r) = &mut self.ready {
            to(r);
        }
    }

    /// End the commands the plan started, ask again where a client would, and read back what changed.
    pub fn finish(mut self, seed: u64) -> Plan {
        let mut settled: Vec<After> = self.upsets.iter().map(|s| After::Done(*s)).collect();
        let calls = self.calls.clone();
        let mut retries = Vec::new();
        for (call, client) in &calls {
            let (lasts, retry) = match &self.steps[*call as usize - 1].act {
                Act::Call { op, scope, .. } => (
                    op.lasts(),
                    (op.kind() == OpKind::StartKeyed).then(|| (scope.clone(), op.clone())),
                ),
                _ => continue,
            };
            settled.push(if lasts || self.stalled(*client) {
                After::Sent(*call)
            } else {
                After::Done(*call)
            });
            retries.extend(retry);
        }
        let ready = self.after_setup();
        let observe = |build: &mut Self, after: &[After], scope: &str, op: Op| {
            let mut all = ready.clone();
            all.extend_from_slice(after);
            build.push(
                all,
                Act::Call {
                    client: SETUP,
                    scope: scope.into(),
                    op,
                },
            )
        };
        // Each command, with the scope and run to read its output back by.
        let mut jobs: Vec<(u32, Option<(String, String)>)> = self
            .jobs
            .iter()
            .map(|j| (j.start, Some((SCOPE.into(), j.run.clone()))))
            .collect();
        let mut scopes = BTreeSet::from([SCOPE.to_string()]);
        for (call, _) in &calls {
            let Act::Call { op, scope, .. } = &self.steps[*call as usize - 1].act else {
                continue;
            };
            scopes.insert(scope.clone());
            if op.starts() {
                let run = matches!(op, Op::Start { .. })
                    .then(|| op.run().map(|r| (scope.clone(), r.to_string())))
                    .flatten();
                jobs.push((*call, run));
            }
        }
        // A client whose answer was lost asks again.
        for (scope, mut op) in retries {
            // A job's id is the caller's to choose again: a key names the command, not the id. Every
            // other retry takes a new one.
            if let Op::Start { job, run, .. } = &mut op
                && run
                    .trim_start_matches('r')
                    .parse::<u32>()
                    .is_ok_and(|n| n % 4 >= 2)
            {
                job.push_str("-again");
            }
            observe(&mut self, &settled, &scope, op);
        }
        let mut finished = settled.clone();
        for (start, _) in &jobs {
            let asked = self
                .steps
                .iter()
                .any(|s| s.act == Act::Finish { step: *start });
            if !asked && !self.unending.contains(start) {
                let mut after = ready.clone();
                after.extend(settled.iter().cloned());
                finished.push(After::Done(self.push(after, Act::Finish { step: *start })));
            }
        }
        for (_, run) in jobs {
            if let Some((scope, run)) = run {
                observe(&mut self, &finished, &scope, Op::Output { run, from: 0 });
            }
        }
        for path in std::mem::take(&mut self.paths) {
            observe(&mut self, &finished, SCOPE, Op::Read { path });
        }
        for scope in scopes {
            observe(&mut self, &finished, &scope, Op::List);
        }
        Plan::new(seed, self.steps)
    }
}
