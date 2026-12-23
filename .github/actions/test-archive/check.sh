#!/usr/bin/env bash
# The tests archive against the checksum uploaded with it. A wrong or missing one is removed and `ok` is
# left unset, so the caller downloads again; with `last`, it fails.
cd "$RUNNER_TEMP" || exit 1
if sha256sum -c tests.tar.zst.sha256; then
  echo "ok=true" >>"$GITHUB_OUTPUT"
elif [ "${1:-}" = last ]; then
  echo "::error::the tests archive arrived wrong three times (missing, or its sha256 does not match)"
  exit 1
else
  echo "::warning::the tests archive did not arrive whole; downloading it again"
  rm -f tests.tar.zst tests.tar.zst.sha256
fi
