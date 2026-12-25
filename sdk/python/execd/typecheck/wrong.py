"""Programs that must not type-check. A line marked ``# wrong`` has to be an error for pyright and for
mypy, and every other line has to be clean: ``run.py`` checks both. Nothing here is ever run."""

import re

from beyond_execd import (
    AsyncSandbox,
    Exit,
    Frame,
    PermissionDeniedError,
    PtySize,
    Sandbox,
    Stdout,
)

URL = "http://sandbox.invalid/"


def right(sb: Sandbox) -> None:
    with Sandbox.connect(URL, token="t") as connected:
        connected.exec(["ls"])
    Sandbox.connect(URL, token=lambda: "t").close()
    result = sb.exec(("ls", "-la"), cwd="/", env={"A": "b"}, stdin=b"x", timeout=1.5, check=True)
    result.check().stdout.decode()
    sb.shell("ls | wc -l", timeout=None)
    with sb.stream(["ls"]) as frames:
        for frame in frames:
            _say(frame)
    try:
        sb.exec(["ls"])
    except PermissionDeniedError as e:
        e.code.upper()


async def right_async(sb: AsyncSandbox) -> None:
    async with AsyncSandbox.connect(URL, token="t") as connected:
        await connected.exec(["ls"])
    opened = await AsyncSandbox.connect(URL)
    await opened.aclose()
    (await sb.exec(["ls"])).check()
    await sb.shell("ls")
    async with sb.stream(["ls"]) as frames:
        async for frame in frames:
            _say(frame)


def _say(frame: Frame) -> None:
    if isinstance(frame, Stdout):
        frame.data.decode()
    elif isinstance(frame, Exit):
        frame.code.bit_length()


def a_command_is_a_list(sb: Sandbox) -> None:
    sb.exec("ls -la")  # wrong
    sb.exec("ls", "-la")  # wrong
    sb.stream("ls")  # wrong
    sb.shell(["ls"])  # wrong
    sb.exec(["ls", 1])  # wrong


def options_are_named(sb: Sandbox) -> None:
    sb.exec(["ls"], "/tmp")  # wrong
    Sandbox.connect(URL, "token")  # wrong
    sb.exec(["ls"], timeout_ms=5)  # wrong
    sb.exec(["ls"], environment={})  # wrong
    sb.stream(["ls"], stdin=b"")  # wrong
    sb.exec(["ls"], env={"A": 1})  # wrong
    sb.exec(["ls"], timeout="5")  # wrong


async def nothing_of_the_sync_client_is_awaited(sb: Sandbox) -> None:
    await sb.exec(["ls"])  # wrong
    await Sandbox.connect(URL)  # wrong


async def every_await_is_written(sb: AsyncSandbox) -> None:
    sb.exec(["ls"]).check()  # wrong
    sb.exec(["ls"]).exit_code.bit_length()  # wrong
    AsyncSandbox.connect(URL).exec(["ls"])  # wrong
    with sb.stream(["ls"]):  # wrong
        pass
    with AsyncSandbox.connect(URL):  # wrong
        pass


def right_jobs(sb: Sandbox, verbose: bool) -> None:
    job = sb.jobs.start(["ls"], id="a", stdin=True, timeout=5)
    job.stdin.write("x", timeout=1.5)
    job.stdin.write_at(0, b"x", eof=True).written.bit_length()
    for raw in job.output(offset="seen"):
        raw.data.decode()
    for said in job.output(text=True, gaps="error"):
        said.data.upper()
    for either in job.output(text=verbose):
        len(either.data)
    job.collect().stdout.decode()
    job.collect(text=True).stderr.upper()
    job.wait_for_output("up").upper()
    job.wait_for_output(re.compile("up")).group(0).upper()
    term = sb.jobs.start(["sh"], pty=PtySize(80, 24))
    term.resize(100, 30)
    sb.jobs.get("a").cursor.upper()
    with sb.jobs.scope("s").start(["sleep", "9"], hold=True) as held:
        held.keep(num=1)


async def right_jobs_async(sb: AsyncSandbox) -> None:
    job = await sb.jobs.start(["ls"])
    async for said in job.output(text=True):
        said.data.upper()
    (await job.collect()).output.decode()
    async with await sb.jobs.start(["sleep", "9"], hold=True) as held:
        await held.wait()


def a_job_is_started_with_a_list(sb: Sandbox) -> None:
    sb.jobs.start("ls -la")  # wrong
    sb.jobs.start(["ls"], "a")  # wrong
    sb.jobs.start(["ls"], stdin=b"x")  # wrong
    sb.jobs.start(["sh"], pty=(80, 24))  # wrong
    sb.jobs.start(["sh"], pty=PtySize(80, 24), stdin=False)  # wrong
    sb.jobs.start(["ls"], timeout="1")  # wrong


def a_job_handle_says_what_it_is(sb: Sandbox) -> None:
    job = sb.jobs.start(["ls"])
    job.resize(80, 24)  # wrong
    job.send_signal("SIGSTOP")  # wrong
    job.send_signal(9)  # wrong
    job.stdin.write(1)  # wrong
    job.output(offset="start")  # wrong
    job.collect().output.upper().encode()  # wrong
    job.collect(text=True).output.decode()  # wrong
    for raw in job.output():
        raw.data.encode()  # wrong
    for said in job.output(text=True):
        said.data.decode()  # wrong
    job.wait_for_output(b"up")  # wrong
    job.wait_for_output("up").group(0)  # wrong
    job.wait(5)  # wrong
    job.wait().exit_code.bit_length()  # wrong
    sb.jobs.remove_ended().append("x")  # wrong


async def a_job_is_awaited(sb: AsyncSandbox) -> None:
    job = await sb.jobs.start(["ls"])
    job.wait().exit_code.bit_length()  # wrong
    job.kill().clear()  # wrong
    for _ in job.output():  # wrong
        pass
    with job:  # wrong
        pass
