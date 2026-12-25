"""The protocol's pure parts: frames, job messages, the HTTP framing. Against the shared vectors."""

from __future__ import annotations

import base64
import json
import struct
from pathlib import Path
from typing import Any

import pytest

from beyond_execd import _kernel as K
from beyond_execd import _wire
from beyond_execd._errors_old import (
    InvalidRequestError,
    ProtocolError,
    TooLargeError,
    TransportError,
)
from beyond_execd._http import Malformed, ResponseReader, Truncated, build_request, parse_url
from beyond_execd._models_old import (
    Exit,
    JobEndFrame,
    ShellExit,
    Signal,
    Stderr,
    StdinWritten,
    Stdout,
    TimedOut,
)

REPO = Path(__file__).resolve().parents[4]
FIXTURES = REPO / "crates/sandbox/tests/fixtures/exec"


def fixture(name: str) -> dict[str, Any]:
    path = FIXTURES / name
    if not path.is_file():
        # Inside a checkout a missing vector is a broken tree, not a skip.
        if (REPO / "Cargo.toml").is_file():
            pytest.fail(f"{path} is missing: expected the shared exec vectors in {FIXTURES}")
        pytest.skip(f"{path} is not available outside the repository")
    loaded: dict[str, Any] = json.loads(path.read_text())
    return loaded


def b64(s: str) -> bytes:
    return base64.b64decode(s)


# ---- stream frames: the reference vectors ------------------------------------------------------------


def run_frames(lines: list[str]) -> tuple[bytes, bytes, list[int], Any, str | None]:
    out, err, shell, end = bytearray(), bytearray(), [], None
    dec = _wire.frame_decoder()
    try:
        for line in lines:
            for f in dec.feed(line.encode() + b"\n"):
                if isinstance(f, Stdout):
                    out += f.data
                elif isinstance(f, Stderr):
                    err += f.data
                elif isinstance(f, ShellExit):
                    shell.append(f.code)
                else:
                    end = f
    except (ProtocolError, TransportError) as e:
        return bytes(out), bytes(err), shell, end, str(e)
    return bytes(out), bytes(err), shell, end, None


def test_the_v12_frame_vectors() -> None:
    for case in fixture("frames.json")["cases"]:
        name, want = case["name"], case["expect"]
        out, err, shell, end, error = run_frames(case["lines"])
        if want.get("invalid"):
            assert error is not None, name
            continue
        wanted_end = want["end"]
        if wanted_end and "error" in wanted_end:
            assert error and wanted_end["error"] in error, name
            continue
        assert error is None, (name, error)
        assert out == b64(want["stdout_base64"]), name
        assert err == b64(want["stderr_base64"]), name
        assert shell == want.get("shell_exits", []), name
        if wanted_end is None:
            assert end is None, name
        elif "exit_code" in wanted_end:
            assert end == Exit(wanted_end["exit_code"]), name
        elif "signal" in wanted_end:
            assert end == Signal(wanted_end["signal"]), name
        else:
            assert end == TimedOut(), name


def test_a_body_that_ends_without_a_final_frame_is_a_broken_stream() -> None:
    dec = _wire.frame_decoder()
    dec.feed(b'{"stdout":"YQ=="}\n')
    with pytest.raises(TransportError):
        dec.eof()


def test_frames_split_across_reads_decode_the_same() -> None:
    body = b'{"stdout":"aGVsbG8K"}\n{}\n{"stderr":"b29wcwo="}\n{"exit_code":3}\n'
    for cut in range(len(body) + 1):
        dec = _wire.frame_decoder()
        got = dec.feed(body[:cut]) + dec.feed(body[cut:])
        assert got == [Stdout(b"hello\n"), Stderr(b"oops\n"), Exit(3)], cut


def test_a_frame_naming_more_than_one_field_is_split_output_first() -> None:
    frames = _wire.decode_line(b'{"stdout":"YQ==","exit_code":1}')
    assert frames == [Stdout(b"a"), Exit(1)]


@pytest.mark.parametrize("line", [b"not json", b"[1]", b'{"stdout":"!!not base64!!"}'])
def test_a_line_that_is_not_a_frame_is_a_protocol_error(line: bytes) -> None:
    with pytest.raises(ProtocolError):
        _wire.decode_line(line)


def test_an_overlong_line_is_refused() -> None:
    with pytest.raises(ProtocolError):
        _wire.LineSplitter().feed(b"x" * (_wire.MAX_FRAME_LINE + 1))


# ---- jobs: the reference vectors --------------------------------------------------------------


def test_the_v13_job_stream_vectors() -> None:
    """Each line of the shared vectors decodes to the facts the kernel is told: which frame, and its numbers."""
    for case in fixture("jobs.json")["streams"]:
        name, want = case["name"], case["expect"]
        started, out, gap, shell, end, end_signal, error = (
            None,
            bytearray(),
            0,
            [],
            None,
            None,
            None,
        )
        for raw in case["lines"]:
            line = _wire.decode_job_line(raw.encode())
            tag, body = line.frame[0], line.frame[1:]
            if tag == 6:  # bad
                error = line.note
                break
            if tag == 1:  # started
                started = line.pgid
            elif tag == 2:  # output
                assert line.data is not None and struct.unpack("<Q", body) == (len(line.data),)
                out += line.data
            elif tag == 3:  # gap
                gap += struct.unpack("<Q", body)[0]
            elif tag == 7:  # shell exit
                shell.append(struct.unpack("<i", body)[0])
            elif tag == 5:  # the end
                code, signal = struct.unpack("<ii", body)
                e = JobEndFrame.of(code, signal, signal != 0)
                end, end_signal = e.code, e.signal
        if want.get("error"):
            assert error and want["error"] in error, name
            continue
        assert error is None, (name, error)
        assert (started, bytes(out), gap, shell, end) == (
            want["started"],
            b64(want["output_base64"]),
            want["gap"],
            want["shell_exits"],
            want["end"],
        ), name
        assert end_signal == want.get("end_signal"), name


def test_the_v13_answer_vectors() -> None:
    for case in fixture("jobs.json")["answers"]:
        want, answer = case["expect"], case["answer"]
        if case["op"] == "read":
            r = _wire.parse_read(answer)
            assert (r.state, r.code, r.offset, r.end, r.data) == (
                want["state"], want["code"], want["offset"], want["end"], b64(want["data_base64"]),
            )  # fmt: skip
            assert r.signal == want.get("signal")
        elif case["op"] == "list":
            got = _wire.parse_list(answer)
            assert [j.id for j in got] == [j["id"] for j in want["jobs"]]
            for g, w in zip(got, want["jobs"], strict=True):
                assert (g.state, g.code, g.kept, g.num, g.kind, g.seen, g.ended, g.label) == (
                    w["state"], w["code"], w["kept"], w["num"], w["kind"], w["seen"],
                    w["ended"], w["label"],
                )  # fmt: skip
                assert g.signal == w.get("signal")
        elif case["op"] == "kill":
            got_s = _wire.parse_survivors(answer)
            assert [(s.id, s.detail) for s in got_s] == [
                (s["id"], s["described"]) for s in want["survivors"]
            ]


# ---- the one-shot envelope, errors ---------------------------------------------------------------------


def test_envelope_streams_are_base64_bytes() -> None:
    body = json.dumps({"exit_code": 2, "stdout": "/wA=", "stderr": ""}).encode()
    r = _wire.parse_envelope("u", body, 100)
    assert (r.exit_code, r.stdout, r.stderr) == (2, b"\xff\x00", b"")


def test_the_cap_is_on_the_decoded_bytes_of_both_streams() -> None:
    body = json.dumps({"exit_code": 0, "stdout": "YWJj", "stderr": "ZGU="}).encode()  # 3 + 2
    assert _wire.parse_envelope("u", body, 5).stdout == b"abc"
    with pytest.raises(TooLargeError):
        _wire.parse_envelope("u", body, 4)


@pytest.mark.parametrize(
    "body",
    [
        b"nope",
        b"[]",
        b'{"stdout":"","stderr":""}',
        b'{"exit_code":"0","stdout":"","stderr":""}',
        b'{"exit_code":0,"stdout":"","stderr":"!!"}',
        b'{"exit_code":0,"stdout":""}',
        b'{"exit_code":0,"stdout":"hi there","stderr":""}',
    ],
)
def test_a_200_that_is_not_the_envelope_is_a_protocol_error(body: bytes) -> None:
    with pytest.raises(ProtocolError):
        _wire.parse_envelope("u", body, 100)


def test_status_codes_map_to_kinds() -> None:
    assert _wire.status_error("u", 401, b"").kind == "auth"
    assert _wire.status_error("u", 403, b"").kind == "auth"
    assert _wire.status_error("u", 422, b"output exceeded the cap").kind == "too_large"
    assert _wire.status_error("u", 422, b"other").kind == "endpoint"
    assert _wire.status_error("u", 500, b"x").kind == "endpoint"
    assert _wire.status_error("u", 500, b"x").status == 500


def test_the_request_body_omits_what_is_absent() -> None:
    body = json.loads(_wire.request_body("ls", ["-l"], cwd=None, timeout_ms=5))
    assert body == {"command": "ls", "args": ["-l"], "timeout_ms": 5}
    body = json.loads(
        _wire.request_body(
            "cat", [], cwd="/w", timeout_ms=1, stdin=b"hi", stream=True, job={"op": "x"}
        )
    )
    assert body["stdin"] == "aGk=" and body["stream"] is True and body["cwd"] == "/w"
    assert body["job"] == {"op": "x"}


# ---- HTTP framing ----------------------------------------------------------------------------------

CHUNKED = (
    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/x-ndjson\r\n\r\n"
    b"5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\nTrailer: x\r\n\r\n"
)
LENGTH = b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\nhello world"
CLOSE = b"HTTP/1.1 200 OK\r\n\r\nhello world"
INTERIM = b"HTTP/1.1 100 Continue\r\n\r\n" + LENGTH


@pytest.mark.parametrize("raw", [CHUNKED, LENGTH, CLOSE, INTERIM])
def test_a_response_parses_at_every_split_point(raw: bytes) -> None:
    for cut in range(len(raw) + 1):
        r = ResponseReader()
        r.feed(raw[:cut]) if cut else None
        r.feed(raw[cut:]) if cut < len(raw) else None
        r.feed(b"")
        assert r.done and r.status == 200 and r.take() == b"hello world", cut


def test_one_byte_at_a_time() -> None:
    r = ResponseReader()
    for i in range(len(CHUNKED)):
        r.feed(CHUNKED[i : i + 1])
    assert r.done and r.take() == b"hello world" and r.is_ndjson


def test_a_truncated_body_is_an_error_but_close_delimited_is_not() -> None:
    for raw in (LENGTH[:-1], CHUNKED[:-6]):
        r = ResponseReader()
        r.feed(raw)
        with pytest.raises(Truncated):
            r.feed(b"")


@pytest.mark.parametrize(
    "raw",
    [
        b"SMTP 250 ok\r\n\r\n",
        b"HTTP/1.1 abc\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nbad header\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nContent-Length: x\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nabc",
    ],
)
def test_malformed_responses(raw: bytes) -> None:
    r = ResponseReader()
    with pytest.raises(Malformed):
        r.feed(raw)


def test_urls() -> None:
    t = parse_url("https://example.com:8443/exec?x=1")
    assert (t.host, t.port, t.path, t.tls, t.host_header) == (
        "example.com",
        8443,
        "/exec?x=1",
        True,
        "example.com:8443",
    )
    t = parse_url("http://[::1]:80")
    assert (t.host, t.port, t.path, t.host_header) == ("::1", 80, "/", "[::1]")
    for bad in ("ftp://x/", "http://", "x", "http://h:99999/"):
        with pytest.raises(InvalidRequestError):
            parse_url(bad)


def test_a_header_with_a_newline_is_refused() -> None:
    with pytest.raises(InvalidRequestError):
        build_request(parse_url("http://h/"), [("Authorization", "Bearer a\r\nX: y")], b"")


def test_the_one_shot_answer_vectors() -> None:
    for case in fixture("output.json")["answers"]:
        name, want = case["name"], case["expect"]
        body = json.dumps(case["answer"]).encode()
        if want.get("invalid"):
            with pytest.raises(ProtocolError):
                _wire.parse_envelope("u", body, 1 << 20)
            continue
        r = _wire.parse_envelope("u", body, 1 << 20)
        assert r.exit_code == want["exit_code"], name
        assert r.stdout == b64(want["stdout_base64"]), name
        assert r.stderr == b64(want["stderr_base64"]), name


# ---- jobs: streams, stdin, signal ----------------------------------------------------------------


def test_job_frames_keep_their_stream_and_the_stdin_echo() -> None:
    err = _wire.decode_job_line(b'{"stderr":"ZXJy"}')
    assert (err.data, err.stderr, err.frame) == (b"err", True, K.Frame.output(3))
    out = _wire.decode_job_line(b'{"stdout":"b3V0"}')
    assert (out.data, out.stderr) == (b"out", False)
    echoed = _wire.decode_job_line(b'{"started":7,"stdin":true}')
    assert (echoed.pgid, echoed.frame) == (7, K.Frame.started("", True))
    plain = _wire.decode_job_line(b'{"started":7,"mark":"ab"}')
    assert (plain.pgid, plain.frame) == (7, K.Frame.started("ab", False))


def test_a_final_frame_keeps_its_time_and_an_absent_one_stays_absent() -> None:
    assert _wire.decode_job_line(b'{"exit_code":3,"ended":1700000000}').ended == 1700000000
    assert _wire.decode_job_line(b'{"signal":9,"ended":1700000001}').ended == 1700000001
    # Absent stays absent: never this client's clock.
    assert _wire.decode_job_line(b'{"exit_code":3}').ended is None
    for bad in (b"-1", b"1.5", b'"1700000000"', b"null", b"true"):
        line = _wire.decode_job_line(b'{"exit_code":0,"ended":' + bad + b"}")
        assert line.frame == K.Frame.BAD, bad


def test_a_line_is_one_fact_and_a_line_it_cannot_hold_is_bad() -> None:
    f = _wire.decode_job_line
    assert f(b"").frame == K.Frame.HEARTBEAT == f(b'{"seq":1}').frame
    assert f(b'{"attached":{"mark":"0a","from":5}}').frame == K.Frame.attached("0a", 5)
    assert f(b'{"signal":9}').frame == K.Frame.exit(0, 9)
    for bad in (
        b"not json",
        b"[1]",
        b'{"error":"x"}',
        b'{"gap":-1}',
        b'{"gap":1.5}',
        b'{"exit_code":4294967296}',
        b'{"stdout":"!!"}',
        b'{"attached":{"mark":"0a"}}',
        b'{"timed_out":true}',
        b'{"started":1,"mark":"' + b"a" * 33 + b'"}',
    ):
        assert f(bad).frame == K.Frame.BAD, bad
    assert f(b'{"error":"lost it"}').note == "lost it"


def test_a_read_answer_names_its_stderr_ranges() -> None:
    v = {"state": "ended", "code": 0, "offset": 0, "end": 9, "data": "QUFBQkJCQ0ND"}
    assert _wire.parse_read(v).stderr_ranges == ()
    assert _wire.parse_read({**v, "stderr_ranges": [[3, 3]]}).stderr_ranges == ((3, 3),)
    with pytest.raises(ProtocolError):
        _wire.parse_read({**v, "stderr_ranges": [[3]]})


def test_a_write_answer_carries_written_and_closed() -> None:
    assert _wire.parse_written({"written": 6}) == StdinWritten(6, False)
    assert _wire.parse_written({"written": 6, "closed": True}) == StdinWritten(6, True)
    with pytest.raises(ProtocolError):
        _wire.parse_written({})


def test_a_request_carries_env_only_when_given() -> None:
    body = _wire.request_body("true", [], cwd=None, timeout_ms=1, env={"A": "b"})
    assert json.loads(body)["env"] == {"A": "b"}
    assert "env" not in json.loads(_wire.request_body("true", [], cwd=None, timeout_ms=1))
