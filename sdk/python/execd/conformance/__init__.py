"""The conformance driver (sdk/conformance/DRIVER.md): JSON lines on stdin, answers on stdout.

    python -m conformance            # the sync client, driver name "python"
    python -m conformance --async    # the asyncio client, driver name "python-async"

A test program, not part of the package. Run it with this directory's parent on ``PYTHONPATH``
(``sdk/conformance/drivers.toml`` does).
"""
