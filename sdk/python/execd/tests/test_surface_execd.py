"""What a job keeps for a later handle, against a real execd."""

from __future__ import annotations

import time

import pytest

from beyond_execd import (
    InvalidRequestError,
    JobExistsError,
    JobKilled,
    KeyConflictError,
    Notify,
    PipedJob,
    PtyJob,
    PtySize,
    Sandbox,
    StdinClosedError,
)

TOKEN = "s3cr3t-token-value"


def scoped(url: str) -> Sandbox:
    return Sandbox.connect(url, scope=f"py-surface-{time.monotonic_ns()}")


def test_a_cursor_goes_on_where_the_output_was_left(execd_url: str) -> None:
    jobs = scoped(execd_url).jobs
    job = jobs.start(["sh", "-c", "printf aaaa; sleep 0.3; printf bbbb"])
    first = b""
    for chunk in job.output():
        first += chunk.data
        break
    again = jobs.resume(job.cursor)
    assert first + b"".join(c.data for c in again.output()) == b"aaaabbbb"
    with pytest.raises(InvalidRequestError):
        jobs.resume(job.cursor[:-1])


def test_the_same_key_is_the_same_job(execd_url: str) -> None:
    jobs = scoped(execd_url).jobs
    first = jobs.start(["echo", "x"], id="k", idempotency_key="same-key")
    assert jobs.start(["echo", "x"], id="k", idempotency_key="same-key").mark == first.mark
    with pytest.raises(KeyConflictError):
        jobs.start(["echo", "y"], id="k", idempotency_key="same-key")
    with pytest.raises(JobExistsError):
        jobs.start(["echo", "x"], id="k", hold=True)


def test_another_handle_writes_stdin_at_the_jobs_position(execd_url: str) -> None:
    jobs = scoped(execd_url).jobs
    job = jobs.start(["cat"], id="cat", stdin=True)
    job.stdin.write("hello ")
    other = jobs.get("cat")
    assert other.stdin.position() == 6
    other.stdin.write("world")
    other.stdin.close()
    assert job.collect().output == b"hello world"
    with pytest.raises(StdinClosedError):
        other.stdin.write("more")


def test_what_is_kept_and_seen_is_read_back(execd_url: str) -> None:
    jobs = scoped(execd_url).jobs
    job = jobs.start(["sh", "-c", "printf abcdef"])
    job.wait()
    with pytest.raises(InvalidRequestError) as e:
        job.keep(num=1, notify=Notify("ftp://example.test/x", token=TOKEN))
    assert TOKEN not in str(e.value) and TOKEN not in repr(Notify("http://x/", token=TOKEN))
    job.keep(num=7, kind="bash", notify=Notify("http://127.0.0.1:9/hook", token=TOKEN))
    job.mark_seen(3)
    info = job.info()
    assert (info.kept, info.num, info.kind, info.seen) == (True, 7, "bash", 3)
    assert b"".join(c.data for c in job.output(offset="seen")) == b"def"


def test_a_signal_is_the_jobs_end_and_wipe_leaves_no_job(execd_url: str) -> None:
    jobs = scoped(execd_url).jobs
    job = jobs.start(["sleep", "30"])
    assert isinstance(job, PipedJob)
    assert job.send_signal("SIGKILL") is True
    end = job.wait(timeout=10)
    assert isinstance(end, JobKilled) and end.signal == 9
    assert job.wait() is end and job.send_signal("SIGKILL") is False
    jobs.start(["sleep", "30"])
    assert jobs.wipe() == ()
    assert jobs.list().jobs == ()


def test_a_terminal_taken_up_again_is_resized(execd_url: str) -> None:
    jobs = scoped(execd_url).jobs
    term = jobs.start(["sh"], pty=PtySize(80, 24))
    term.stdin.write("stty size\n")
    assert term.wait_for_output("24 80", timeout=10)
    view = jobs.resume(term.cursor)
    assert isinstance(view, PtyJob)
    view.resize(120, 40)
    view.stdin.write("stty size; exit\n")
    assert view.wait_for_output("40 120", timeout=10)
    view.wait(timeout=10, remove=True)
