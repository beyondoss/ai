//! Handwritten histories: each helper appends what a director would have written.
#![allow(dead_code)]

pub mod universe;

use execd_sim::history::{
    Answer, Chunk, Event, Fault, GRANTED, History, Leftover, Op, QUEUED, Row, SYNCED, SYNCING,
    Witness,
};
use execd_sim::oracle::{Promise, Verdict, judge};

#[derive(Default)]
pub struct H {
    pub events: Vec<Event>,
    next: u32,
}

impl H {
    pub fn send_as(&mut self, scope: &str, op: Op) -> u32 {
        self.next += 1;
        self.events.push(Event::Sent {
            id: self.next,
            scope: scope.into(),
            op,
        });
        self.next
    }
    pub fn send(&mut self, op: Op) -> u32 {
        self.send_as("a", op)
    }
    pub fn answer(&mut self, id: u32, answer: Answer) {
        self.events.push(Event::Answered { id, answer });
    }
    pub fn call_as(&mut self, scope: &str, op: Op, answer: Answer) {
        let id = self.send_as(scope, op);
        self.answer(id, answer);
    }
    pub fn call(&mut self, op: Op, answer: Answer) {
        self.call_as("a", op, answer);
    }
    pub fn left(&mut self, id: u32) {
        self.events.push(Event::Left { id });
    }
    pub fn saw(&mut self, w: Witness) {
        self.events.push(Event::Witness(w));
    }

    pub fn point(&mut self, name: &str, id: Option<u32>) {
        self.events.push(Event::Point {
            name: name.into(),
            id,
        });
    }
    pub fn queued(&mut self, id: u32) {
        self.point(QUEUED, Some(id));
    }
    pub fn granted(&mut self, id: u32) {
        self.point(GRANTED, Some(id));
    }
    pub fn syncing(&mut self) {
        self.point(SYNCING, None);
    }
    /// A pass that began here and ended here.
    pub fn synced(&mut self) {
        self.syncing();
        self.point(SYNCED, None);
    }
    pub fn power_loss(&mut self) {
        self.events.push(Event::Fault(Fault::PowerLoss));
    }

    pub fn start(&mut self, run: &str, key: Option<&str>) {
        self.call(start(run, key), started(run));
    }
    pub fn ran(&mut self, run: &str, pid: u32) {
        self.saw(Witness::Ran {
            run: run.into(),
            pid,
        });
    }
    pub fn wrote(&mut self, run: &str, data: &str) {
        self.saw(Witness::Wrote {
            run: run.into(),
            stderr: false,
            data: data.into(),
        });
    }
    pub fn exited(&mut self, run: &str, code: i32) {
        self.saw(Witness::Exited {
            run: run.into(),
            code,
        });
    }
    pub fn output(&mut self, run: &str, asked: u64, from: u64, data: &str, done: bool) {
        self.call(
            Op::Output {
                run: run.into(),
                from: asked,
            },
            Answer::Output {
                from,
                chunks: vec![Chunk {
                    stderr: false,
                    data: data.into(),
                }],
                done,
            },
        );
    }
    pub fn write(&mut self, path: &str, value: &str) {
        self.call(write(path, value), Answer::Ok);
    }
    pub fn read(&mut self, path: &str, value: Option<&str>) {
        self.call(
            Op::Read { path: path.into() },
            Answer::Value(value.map(Into::into)),
        );
    }
    pub fn probe(&mut self, took_ms: Option<u64>) {
        self.saw(Witness::Probe {
            what: "/livez".into(),
            took_ms,
        });
    }

    /// Calm, settle, then what every after-calm promise looks at: each run's processes, the list of
    /// scope `a`, and what is left over.
    pub fn settle(&mut self, processes: &[(&str, &[u32])], rows: &[(&str, Option<i32>)]) {
        self.settle_with(processes, rows, Vec::new());
    }
    pub fn settle_with(
        &mut self,
        processes: &[(&str, &[u32])],
        rows: &[(&str, Option<i32>)],
        leftovers: Vec<Leftover>,
    ) {
        self.events.push(Event::Calm);
        self.events.push(Event::Settled);
        self.probe(Some(1));
        for (run, alive) in processes {
            self.saw(Witness::Processes {
                run: (*run).into(),
                alive: alive.to_vec(),
            });
        }
        let rows = rows
            .iter()
            .map(|(run, ended)| Row {
                notify_lost: false,
                run: (*run).into(),
                ended: *ended,
            })
            .collect();
        self.call(Op::List, Answer::Rows(rows));
        self.saw(Witness::Leftovers(leftovers));
    }

    pub fn history(&self) -> History {
        History::new(1000, self.events.clone())
    }
    pub fn judge(&self) -> Verdict {
        judge(&self.history())
    }
    #[track_caller]
    pub fn holds(&self) {
        let v = self.judge();
        assert!(v.passed(), "{v:#?}");
    }
    #[track_caller]
    pub fn breaks(&self, p: Promise) {
        let v = self.judge();
        assert!(v.broke(p), "{p:?} not broken: {v:#?}");
        for violation in &v.violations {
            assert!(violation.events.iter().all(|e| *e < self.events.len()));
            assert!(!violation.events.is_empty());
        }
    }
}

pub fn start(run: &str, key: Option<&str>) -> Op {
    Op::Start {
        job: "j".into(),
        run: run.into(),
        key: key.map(Into::into),
        pty: false,
        overflow: false,
    }
}
pub fn started(run: &str) -> Answer {
    Answer::Started {
        run: run.into(),
        unsaved: false,
    }
}
pub fn write(path: &str, value: &str) -> Op {
    Op::Write {
        path: path.into(),
        value: value.into(),
        over: None,
    }
}
pub fn write_over(path: &str, value: &str, over: &str) -> Op {
    Op::Write {
        path: path.into(),
        value: value.into(),
        over: Some(over.into()),
    }
}
pub fn failed(changed: &[&str]) -> Answer {
    Answer::Error {
        code: 409,
        changed: changed.iter().map(|p| (*p).into()).collect(),
        later: Vec::new(),
    }
}
pub fn stop(run: &str) -> Op {
    Op::Stop {
        run: run.into(),
        remove: false,
    }
}
pub fn stopped(survivors: &[u32]) -> Answer {
    Answer::Stopped {
        survivors: survivors.to_vec(),
    }
}
