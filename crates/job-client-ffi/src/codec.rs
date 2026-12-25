//! Bytes in, bytes out: the encoding of the kernel's state, events and actions. Every function here is
//! one call into `job_client` between a decode and an encode. A decision does not belong here:
//! `tests/no_decision.rs` fails on a branch, a loop or a comparison in this file.
//!
//! Layout. All integers little-endian. A mark is 33 bytes: its length, then 32 bytes. A state is the
//! 96 bytes `[phase, flow, mode, remove_on_exit, stdin_open, pty_open, key_sent, kept, announced, reached, key u64, mark, offset u64, pending u64, misses u32,
//! since_ms u64, until_ms u64, beat_s u32, term, cols u16, rows u16]`. A stdin write's state is the 29 bytes `[phase, at u64, end u64, misses u32, until_ms u64]`. Tags are the order the variants are declared in `job_client::step`, except the actions `Reconnecting` (10), `Started` (11), `Attached` (12), `ShellExit` (13) and `Kill` (14), and the event `Unreached` (9).

use job_client::step::{
    Action, Authority, Class, Event, Flow, Frame, Mark, Mode, Op, Phase, State,
    authority as k_authority, classify as k_classify, silence_ms, step as k_step,
};
use job_client::write::{WAction, WEvent, WPhase, WState, body_of, wstep as k_wstep};

/// The input is cut short or has an unknown tag or an invalid mark.
pub const BAD_INPUT: i32 = -1;
/// The output buffer is smaller than the answer.
pub const SHORT_OUT: i32 = -2;
/// The cursor's fields are not a cursor.
pub const BAD_CURSOR: i32 = -3;

type R<T> = Result<T, i32>;

struct Rd<'a>(&'a [u8]);

impl Rd<'_> {
    fn take<const N: usize>(&mut self) -> R<[u8; N]> {
        let (head, tail) = self.0.split_first_chunk::<N>().ok_or(BAD_INPUT)?;
        self.0 = tail;
        Ok(*head)
    }
    fn u8(&mut self) -> R<u8> {
        Ok(self.take::<1>()?[0])
    }
    fn u16(&mut self) -> R<u16> {
        self.take().map(u16::from_le_bytes)
    }
    fn u32(&mut self) -> R<u32> {
        self.take().map(u32::from_le_bytes)
    }
    fn i32(&mut self) -> R<i32> {
        self.take().map(i32::from_le_bytes)
    }
    fn u64(&mut self) -> R<u64> {
        self.take().map(u64::from_le_bytes)
    }
    fn flag(&mut self) -> R<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(BAD_INPUT),
        }
    }
    fn rest(&mut self) -> &[u8] {
        std::mem::take(&mut self.0)
    }
    /// A field: its length (u16), then its bytes.
    fn field(&mut self) -> R<Vec<u8>> {
        let n = self.u16()?;
        let (head, tail) = self.0.split_at_checked(usize::from(n)).ok_or(BAD_INPUT)?;
        self.0 = tail;
        Ok(head.to_vec())
    }
    fn mark(&mut self) -> R<Mark> {
        let len = self.u8()?;
        let body = self.take::<32>()?;
        match len {
            0 => Ok(Mark::none()),
            n => Mark::from_bytes(body.get(..usize::from(n)).ok_or(BAD_INPUT)?).ok_or(BAD_INPUT),
        }
    }
    fn mode(&mut self) -> R<Mode> {
        match self.u8()? {
            0 => Ok(Mode::Follow),
            1 => Ok(Mode::Watch),
            _ => Err(BAD_INPUT),
        }
    }
    fn state(&mut self) -> R<State> {
        let phase = match self.u8()? {
            0 => Phase::Idle,
            1 => Phase::Starting,
            2 => Phase::Opening,
            3 => Phase::Confirming,
            4 => Phase::Streaming,
            5 => Phase::Backoff,
            6 => Phase::ExitHeld,
            7 => Phase::Removing,
            8 => Phase::Done,
            _ => return Err(BAD_INPUT),
        };
        let flow = match self.u8()? {
            0 => Flow::Start,
            1 => Flow::Attach,
            2 => Flow::Remove,
            _ => return Err(BAD_INPUT),
        };
        Ok(State {
            phase,
            flow,
            mode: self.mode()?,
            remove_on_exit: self.flag()?,
            stdin_open: self.flag()?,
            pty_open: self.flag()?,
            key_sent: self.flag()?,
            kept: self.flag()?,
            announced: self.flag()?,
            reached: self.flag()?,
            key: self.u64()?,
            mark: self.mark()?,
            offset: self.u64()?,
            pending: self.u64()?,
            misses: self.u32()?,
            since_ms: self.u64()?,
            until_ms: self.u64()?,
            beat_s: self.u32()?,
            term: self.flag()?,
            cols: self.u16()?,
            rows: self.u16()?,
        })
    }
    fn frame(&mut self) -> R<Frame> {
        match self.u8()? {
            0 => Ok(Frame::Attached {
                mark: self.mark()?,
                from: self.u64()?,
            }),
            1 => Ok(Frame::Started {
                mark: self.mark()?,
                stdin: self.flag()?,
                pty: self.flag()?,
                key: self.flag()?,
            }),
            2 => Ok(Frame::Output { len: self.u64()? }),
            3 => Ok(Frame::Gap { n: self.u64()? }),
            4 => Ok(Frame::Heartbeat),
            5 => Ok(Frame::Exit {
                code: self.i32()?,
                signal: self.i32()?,
            }),
            6 => Ok(Frame::Bad),
            7 => Ok(Frame::ShellExit { code: self.i32()? }),
            _ => Err(BAD_INPUT),
        }
    }
    fn opt_u64(&mut self) -> R<Option<u64>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u64()?)),
            _ => Err(BAD_INPUT),
        }
    }

    fn wstate(&mut self) -> R<WState> {
        Ok(WState {
            phase: match self.u8()? {
                0 => WPhase::Idle,
                1 => WPhase::Sending,
                2 => WPhase::Waiting,
                3 => WPhase::Done,
                _ => return Err(BAD_INPUT),
            },
            at: self.u64()?,
            end: self.u64()?,
            misses: self.u32()?,
            until_ms: self.u64()?,
            take: self.flag()?,
            placed: self.flag()?,
            // Nine bytes either way, so that a state has one length (`put_opt_u64`).
            fence: match (self.u8()?, self.u64()?) {
                (0, 0) => None,
                (1, n) => Some(n),
                _ => return Err(BAD_INPUT),
            },
        })
    }

    /// A write's event. An answer's trailing bytes are the refusal's `error` text, which the kernel reads.
    fn wevent(&mut self) -> R<WEvent> {
        match self.u8()? {
            0 => Ok(WEvent::Go),
            1 => Ok(WEvent::Answered {
                status: self.u16()?,
                retry_after_s: self.u32()?,
                authority: authority_byte(self.u8()?)?,
                closed: self.flag()?,
                written: self.opt_u64()?,
                fence: self.opt_u64()?,
                body: body_of(self.rest()),
            }),
            2 => Ok(WEvent::Broke),
            3 => Ok(WEvent::Tick),
            4 => Ok(WEvent::Close),
            _ => Err(BAD_INPUT),
        }
    }

    fn event(&mut self) -> R<Event> {
        match self.u8()? {
            0 => Ok(Event::Go),
            // An encoder that predates the authority sends tag 1: its answer is not the backend's own.
            1 => Ok(Event::Answered {
                status: self.u16()?,
                retry_after_s: self.u32()?,
                authority: Authority::NotAuthoritative,
            }),
            8 => Ok(Event::Answered {
                status: self.u16()?,
                retry_after_s: self.u32()?,
                authority: authority_byte(self.u8()?)?,
            }),
            2 => Ok(Event::Frame(self.frame()?)),
            3 => Ok(Event::Broke),
            4 => Ok(Event::Tick),
            5 => Ok(Event::ExitTaken),
            6 => Ok(Event::Close),
            7 => Ok(Event::Deadline),
            9 => Ok(Event::Unreached),
            10 => Ok(Event::Resize {
                cols: self.u16()?,
                rows: self.u16()?,
            }),
            _ => Err(BAD_INPUT),
        }
    }
}

fn put_mark(v: &mut Vec<u8>, m: &Mark) {
    v.push(m.len);
    v.extend_from_slice(&m.b);
}

fn put_state(v: &mut Vec<u8>, s: &State) {
    v.push(s.phase as u8);
    v.push(s.flow as u8);
    v.push(s.mode as u8);
    v.push(u8::from(s.remove_on_exit));
    v.push(u8::from(s.stdin_open));
    v.push(u8::from(s.pty_open));
    v.push(u8::from(s.key_sent));
    v.push(u8::from(s.kept));
    v.push(u8::from(s.announced));
    v.push(u8::from(s.reached));
    v.extend_from_slice(&s.key.to_le_bytes());
    put_mark(v, &s.mark);
    v.extend_from_slice(&s.offset.to_le_bytes());
    v.extend_from_slice(&s.pending.to_le_bytes());
    v.extend_from_slice(&s.misses.to_le_bytes());
    v.extend_from_slice(&s.since_ms.to_le_bytes());
    v.extend_from_slice(&s.until_ms.to_le_bytes());
    v.extend_from_slice(&s.beat_s.to_le_bytes());
    v.push(u8::from(s.term));
    v.extend_from_slice(&s.cols.to_le_bytes());
    v.extend_from_slice(&s.rows.to_le_bytes());
}

fn put_wstate(v: &mut Vec<u8>, s: &WState) {
    v.push(s.phase as u8);
    v.extend_from_slice(&s.at.to_le_bytes());
    v.extend_from_slice(&s.end.to_le_bytes());
    v.extend_from_slice(&s.misses.to_le_bytes());
    v.extend_from_slice(&s.until_ms.to_le_bytes());
    v.push(u8::from(s.take));
    v.push(u8::from(s.placed));
    put_opt_u64(v, s.fence);
}

/// Always nine bytes, so that a state has one length.
fn put_opt_u64(v: &mut Vec<u8>, n: Option<u64>) {
    match n {
        None => v.extend_from_slice(&[0; 9]),
        Some(n) => {
            v.push(1);
            v.extend_from_slice(&n.to_le_bytes());
        }
    }
}

fn put_waction(v: &mut Vec<u8>, a: &WAction) {
    match a {
        WAction::Send { at, fence } => {
            v.push(0);
            v.extend_from_slice(&at.to_le_bytes());
            put_opt_u64(v, *fence);
        }
        WAction::Take => v.push(4),
        WAction::Sleep { until_ms } => {
            v.push(1);
            v.extend_from_slice(&until_ms.to_le_bytes());
        }
        WAction::Done { written, closed } => {
            v.push(2);
            v.extend_from_slice(&written.to_le_bytes());
            v.push(u8::from(*closed));
        }
        WAction::Fail {
            fault,
            status,
            held,
        } => {
            v.push(3);
            v.push(*fault as u8);
            v.extend_from_slice(&status.to_le_bytes());
            put_opt_u64(v, *held);
        }
    }
}

fn put_action(v: &mut Vec<u8>, a: &Action) {
    match a {
        Action::Start { key, silence_ms } => {
            v.push(0);
            v.extend_from_slice(&key.to_le_bytes());
            v.extend_from_slice(&silence_ms.to_le_bytes());
        }
        Action::OpenAttach {
            offset,
            mark,
            silence_ms,
        } => {
            v.push(1);
            v.extend_from_slice(&offset.to_le_bytes());
            put_mark(v, mark);
            v.extend_from_slice(&silence_ms.to_le_bytes());
        }
        Action::CloseStream => v.push(2),
        Action::Deliver { at, len, dropped } => {
            v.push(3);
            v.extend_from_slice(&at.to_le_bytes());
            v.extend_from_slice(&len.to_le_bytes());
            v.extend_from_slice(&dropped.to_le_bytes());
        }
        Action::DeliverExit {
            code,
            signal,
            dropped,
            killed,
        } => {
            v.push(4);
            v.extend_from_slice(&code.to_le_bytes());
            v.extend_from_slice(&signal.to_le_bytes());
            v.extend_from_slice(&dropped.to_le_bytes());
            v.push(u8::from(*killed));
        }
        Action::Sleep { until_ms } => {
            v.push(5);
            v.extend_from_slice(&until_ms.to_le_bytes());
        }
        Action::Remove { mark } => {
            v.push(6);
            put_mark(v, mark);
        }
        Action::Fail {
            fault,
            status,
            offset,
        } => {
            v.push(7);
            v.push(*fault as u8);
            v.extend_from_slice(&status.to_le_bytes());
            v.extend_from_slice(&offset.to_le_bytes());
        }
        Action::Finish => v.push(8),
        Action::Detached => v.push(9),
        Action::Kill => v.push(14),
        Action::Started { mark, stdin, pty } => {
            v.push(11);
            put_mark(v, mark);
            v.push(u8::from(*stdin));
            v.push(u8::from(*pty));
        }
        Action::Attached { mark, from } => {
            v.push(12);
            put_mark(v, mark);
            v.extend_from_slice(&from.to_le_bytes());
        }
        Action::ShellExit { code } => {
            v.push(13);
            v.extend_from_slice(&code.to_le_bytes());
        }
        Action::Resize { cols, rows } => {
            v.push(15);
            v.extend_from_slice(&cols.to_le_bytes());
            v.extend_from_slice(&rows.to_le_bytes());
        }
        Action::Reconnecting { attempts, since_ms } => {
            v.push(10);
            v.extend_from_slice(&attempts.to_le_bytes());
            v.extend_from_slice(&since_ms.to_le_bytes());
        }
    }
}

/// The answer, copied to the front of `out`; its length.
fn finish(out: &mut [u8], answer: &[u8]) -> R<usize> {
    out.get_mut(..answer.len())
        .ok_or(SHORT_OUT)?
        .copy_from_slice(answer);
    Ok(answer.len())
}

/// `State::for_start`: `[key u64, mode, remove_on_exit, beat_s u32, stdin_open, pty_open, key_sent, kept, cols u16, rows u16]`
/// -> a state. `cols` and `rows` are the terminal the start asks for, and mean nothing without `pty_open`.
pub fn state_for_start(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let (key, mode, remove, beat) = (r.u64()?, r.mode()?, r.flag()?, r.u32()?);
    let (stdin, pty, key_sent, kept) = (r.flag()?, r.flag()?, r.flag()?, r.flag()?);
    let s = State::for_start(
        key,
        mode,
        remove,
        beat,
        stdin,
        pty,
        key_sent,
        kept,
        r.u16()?,
        r.u16()?,
    );
    let mut v = Vec::new();
    put_state(&mut v, &s);
    finish(out, &v)
}

/// `State::for_attach`: `[mark, offset u64, mode, remove_on_exit, beat_s u32, term, cols u16, rows u16]` -> a state.
/// `term` says the job is on a terminal; `cols` and `rows` are the size the handle last set (0 and 0: none).
pub fn state_for_attach(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let (mark, offset, mode, remove, beat) = (r.mark()?, r.u64()?, r.mode()?, r.flag()?, r.u32()?);
    let s = State::for_attach(
        mark,
        offset,
        mode,
        remove,
        beat,
        r.flag()?,
        r.u16()?,
        r.u16()?,
    );
    let mut v = Vec::new();
    put_state(&mut v, &s);
    finish(out, &v)
}

/// `State::for_cursor`: `[mode, remove_on_exit, beat_s u32, term, cols u16, rows u16, cursor bytes...]` -> a state.
pub fn state_for_cursor(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let (mode, remove, beat) = (r.mode()?, r.flag()?, r.u32()?);
    let (term, cols, rows) = (r.flag()?, r.u16()?, r.u16()?);
    let c = job_client::decode_bytes(r.rest()).map_err(|_| BAD_CURSOR)?;
    let s = State::for_cursor(&c, mode, remove, beat, term, cols, rows);
    let mut v = Vec::new();
    put_state(&mut v, &s);
    finish(out, &v)
}

/// `step`: `[state, event, now u64, draw u32]` -> `[state, n u8, action * n]`.
pub fn step(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let (s, ev, now, draw) = (r.state()?, r.event()?, r.u64()?, r.u32()?);
    let (t, actions) = k_step(s, ev, now, draw);
    let mut v = Vec::new();
    put_state(&mut v, &t);
    v.push(u8::try_from(actions.len()).map_err(|_| SHORT_OUT)?);
    actions.iter().for_each(|a| put_action(&mut v, a));
    finish(out, &v)
}

/// `write_state`: `[at opt, len u64, take u8, fence opt]` -> a write's state, not yet sent (`opt` is a flag
/// byte, then the u64 when it is 1). No `at`: the take says where the write goes.
pub fn write_state(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let (at, len, take, fence) = (r.opt_u64()?, r.u64()?, r.flag()?, r.opt_u64()?);
    let s = WState::new(at, len, take, fence).ok_or(BAD_INPUT)?;
    let mut v = Vec::new();
    put_wstate(&mut v, &s);
    finish(out, &v)
}

/// `write_step`: `[wstate, now u64, draw u32, wevent]` -> `[wstate, n u8, waction * n]`. A state whose `at`
/// is past its `end` is not one the kernel made.
pub fn write_step(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let (s, now, draw, ev) = (r.wstate()?, r.u64()?, r.u32()?, r.wevent()?);
    let (t, actions) = k_wstep(s, ev, now, draw);
    let mut v = Vec::new();
    put_wstate(&mut v, &t);
    v.push(u8::try_from(actions.len()).map_err(|_| SHORT_OUT)?);
    actions.iter().for_each(|a| put_waction(&mut v, a));
    finish(out, &v)
}

/// An answer's authority: `0` not the backend's own, `1` the sandbox is gone, `2` the session has ended.
fn authority_byte(b: u8) -> R<Authority> {
    match b {
        0 => Ok(Authority::NotAuthoritative),
        1 => Ok(Authority::SandboxGone),
        2 => Ok(Authority::SessionEnded),
        _ => Err(BAD_INPUT),
    }
}

/// `authority`: `[status u16, code flag u8 (then code u64 when 1), message, code_text, sandbox_id, ours]` (each of the
/// four a u16 length and its bytes) -> `[authority u8]`: the kernel's one reading of a refusal's JSON fields, so no
/// host decides whether an answer says the sandbox is gone or the session has ended.
pub fn authority(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let status = r.u16()?;
    let code_num = match r.u8()? {
        0 => None,
        1 => Some(r.u64()?),
        _ => return Err(BAD_INPUT),
    };
    let message = r.field()?;
    let code_text = r.field()?;
    let sandbox_id = r.field()?;
    let ours = r.field()?;
    let a = k_authority(status, &message, code_num, &code_text, &sandbox_id, &ours);
    finish(out, &[a as u8])
}

/// `classify`: `[op, status u16, authority u8 (optional)]` -> `[class]` (0 go on, 1 retry, 2 + fault: terminal).
pub fn classify(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let op = match r.u8()? {
        0 => Op::Start,
        1 => Op::Attach,
        2 => Op::Remove,
        3 => Op::Other,
        _ => return Err(BAD_INPUT),
    };
    let status = r.u16()?;
    // The authority is an optional trailing byte: without it the answer is not the backend's own.
    let auth = match r.rest() {
        [] => Authority::NotAuthoritative,
        [b] => authority_byte(*b)?,
        _ => return Err(BAD_INPUT),
    };
    let v = match k_classify(op, status, auth) {
        Class::Ok => vec![0],
        Class::Retry => vec![1],
        Class::Terminal(f) => vec![2, f as u8],
    };
    finish(out, &v)
}

/// `silence_ms`: `[beat_s u32]` -> `[u64]`.
pub fn silence(input: &[u8], out: &mut [u8]) -> R<usize> {
    let ms = silence_ms(Rd(input).u32()?);
    finish(out, &ms.to_le_bytes())
}

/// The cursor a held state resumes from: `[state, scope len u8, scope, id...]` -> the cursor string.
pub fn cursor_of(input: &[u8], out: &mut [u8]) -> R<usize> {
    let mut r = Rd(input);
    let s = r.state()?;
    let scope_len = usize::from(r.u8()?);
    let rest = r.rest();
    let (scope, id) = rest.split_at_checked(scope_len).ok_or(BAD_INPUT)?;
    let c =
        job_client::Cursor::new(scope, id, s.mark.as_bytes(), s.offset).map_err(|_| BAD_CURSOR)?;
    finish(out, &job_client::encode_bytes(&c))
}

/// `decode_bytes`: `[cursor bytes...]` -> `[scope len u8, scope, id len u8, id, mark len u8, mark, offset u64]`, or
/// `BAD_CURSOR`: the kernel's one reading of a cursor, so no host splits the string itself.
pub fn decode_cursor(input: &[u8], out: &mut [u8]) -> R<usize> {
    let c = job_client::decode_bytes(input).map_err(|_| BAD_CURSOR)?;
    let mut v = Vec::new();
    put_field(&mut v, c.scope())?;
    put_field(&mut v, c.id())?;
    put_field(&mut v, c.mark())?;
    v.extend_from_slice(&c.offset().to_le_bytes());
    finish(out, &v)
}

/// One cursor field: its length, then its bytes.
fn put_field(v: &mut Vec<u8>, field: &[u8]) -> R<()> {
    v.push(u8::try_from(field.len()).map_err(|_| BAD_CURSOR)?);
    v.extend_from_slice(field);
    Ok(())
}
