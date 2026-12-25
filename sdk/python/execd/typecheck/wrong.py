"""Programs that must not type-check. A line marked ``# wrong`` has to be an error for pyright and for
mypy, and every other line has to be clean: ``run.py`` checks both. Nothing here is ever run."""

from beyond_execd import AsyncSandbox, Exit, Frame, PermissionDeniedError, Sandbox, Stdout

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
