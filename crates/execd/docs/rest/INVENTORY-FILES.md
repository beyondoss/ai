# File-operation capability inventory (execd REST parity, file half)

Sources. Beyond = `git show d95e396e5094:<path>` (origin/main). "B:" paths below are relative to `primitives/sandbox/exec/src/` in Beyond:
`B:files.rs` (636 lines), `B:files/guest_routes.rs` (91), `B:files/tests/blocked.rs`, `B:main.rs`; also `api/cmd/api/guest/openapi.json`, `guide.md`.
ai = `/home/jared/ai/crates/...`: `sandbox/src/fs.rs`, `sandbox/src/fs/shell.rs`, `agent/src/tools/{read,write,edit,grep,find,ls}.rs`, `agent/src/tools/fs/local.rs`, `sandbox-mcp/src/server.rs`, `sandbox/src/bulk.rs`, spec `sdk/conformance/FILES-OVER-EXEC.md`.

---------------------------------------------------------------------------
## 1. Beyond native routes

Routing: `ROUTES` = `/openapi.json`, `/capabilities`, `/files`, `/files/stat`, `/files/list`, `/files/search` (B:guest_routes.rs:17-24). Hook is installed in `B:main.rs:324` with root = execd workdir (`SANDBOX_EXEC_WORKDIR`, `main.rs:56,235`). Methods: GET everywhere, PUT only on `/files`; else 405 `{"error":"method_not_allowed"}` + `Allow: GET, PUT` or `GET` (B:files.rs:61-71). No HEAD, no DELETE/POST/PATCH.

Common to all file routes (B:files.rs `serve` 110-202):
- Auth: bearer checked by execd; the hook additionally re-probes admission over loopback (`admission_status` 90-108, 3 s timeout): 200 ok, 401 `{"error":"unauthorized"}`, anything else 503 `{"error":"unavailable"}` (117-121). Retired/closed gate => 503.
- Concurrency: 2 transfer slots (`SLOTS`, :21); a third request, including `/capabilities` and `/openapi.json`, gets 503 `{"error":"busy"}` (75-77). Slot held until response bytes are flushed (`Payload`, 227-233).
- Query parsing (136-151): only `path` (and `q` on search) allowed. Unknown key, duplicate key, empty value, value containing NUL or U+FFFD, value > 4096 bytes => 400 `invalid_parameter`. Missing `path` => 400 `missing_path`; search missing `q` => 400 `missing_query`.
- Every response carries `Cache-Control: no-store`; errors are `application/json` `{"error":"<code>"}` only (no message) (response/error 234-252).
- Path resolution (`perform` 296-317): start from an O_DIRECTORY fd of root; walk `Path::components()`; `CurDir` skipped, `Normal` opened component by component with `O_NOFOLLOW|O_NONBLOCK` (+O_DIRECTORY for intermediate dirs) through `/proc/self/fd/N` (269-283); `ParentDir`, `RootDir`, `Prefix` => `InvalidInput` => 400 `invalid_path`. So: no absolute paths, no `..`, no symlink at ANY component (including the final one) => ELOOP => 400 `invalid_path` (195). Only regular files and directories open (278-281); FIFO/socket/device => 400.
- Error map (188-197): PermissionDenied 403 `permission_denied`; NotFound 404 `not_found`; FileTooLarge 413 `too_large`; InvalidInput/NotADirectory/IsADirectory/ELOOP 400 `invalid_path`; else 500 `file_error`. Spec text for 403 says "traffic or file permission denied" (edge may emit a different body: `{code,message}`) (openapi FileError).
- Process runs as root in the guest (files.rs:2 comment), so 403 from file mode is rare in practice.
- Blocking work runs in `spawn_blocking`; a disconnected PUT still completes and still counts as active until done (tests/blocked.rs).

| Route | Params | Request | Response (200) | Route-specific errors / limits (file:line) |
|---|---|---|---|---|
| `GET /openapi.json` | none | none | `application/json`, embedded `api/cmd/api/guest/openapi.json` bytes (files.rs:123-130) | auth + slot only |
| `GET /capabilities` | none | none | `application/json` `{"files":["read","write","stat","list","search"],"max_file_bytes":33554432}` (guest_routes.rs:35-60) | auth + slot only |
| `GET /files` | `path` (required, string, 1..4096 bytes, relative to workdir) | none | `application/octet-stream`, raw bytes, no Content-Disposition, no Content-Length-specific logic, whole file buffered | file > 32 MiB (`MAX`, guest_routes.rs:5) => 413 `too_large` by `meta.len()` (files.rs:334) and again after bounded read (338-341). Directory => 400 `invalid_path` (357). No offset/range/`Range` header support; no ETag/mtime. |
| `PUT /files` | `path` | `Content-Type` must be exactly `application/octet-stream` else 415 `expected_binary` (152-160); body = whole file | `application/json` `FileInfo {path, kind:"file", size_bytes}` (318-327). Same 200 for create and replace (no 201) | `Content-Length` > 32 MiB => 413 (166); body streamed through `Limited(MAX)` => 413 (172); incomplete/timeout (120 s) / h2 reset / length mismatch => 400 `incomplete_upload` (170-176, 217-222); parent dir must exist (else 404); final component is a symlink or directory => 400 `invalid_path` (319-323). Atomic: `NamedTempFile` in the parent dir, `persist` (rename) over target (324-326). Result mode = tempfile default (0600), owner = root; existing mode/ownership NOT preserved (guide.md:631). No append, no create-only, no If-Match/mtime guard, no mkdir -p. |
| `GET /files/stat` | `path` | none | JSON `FileInfo {path, kind:"file"\|"directory", size_bytes}` (332). `path` echoed as given | missing 404. Symlink/FIFO/special => 400 (not described as a kind). `size_bytes` for a dir is the inode size (`meta.len()`). No mtime, mode, owner, writable. |
| `GET /files/list` | `path` (dir) | none | JSON `Page{entries:[FileInfo], truncated}` (344-356) | Non-directory => 400. Immediate children only. Entry `path` = request path joined with child name (`prefix.join`, 386), so `path=.` yields `./name`. Includes dotfiles. Skips symlinks, FIFOs, sockets, devices (`!is_dir && !is_file` after lstat-style `file_type`, 383-385). Unordered (readdir order). Caps: 500 entries (`LIMIT`), 4096 directory entries examined (`remaining`), 32 MiB budget field is shared with search; hitting any => `truncated:true` (376-379). Names not valid UTF-8 or path > 4096 => entry skipped, `truncated:true` (387-390). Each child is `open`ed (391): one child that errors (EACCES, ELOOP from a racing symlink swap) aborts the WHOLE list via `?` with that child's error status. |
| `GET /files/search` | `path` (dir only), `q` (required, literal, 1..4096) | none | JSON `Page{entries:[Hit{path,line,byte_column}], truncated}` (415-421) | Search over a regular-file `path` => 400 `invalid_path` (only dirs accepted, 344). Literal, case-sensitive `str::find` (415); no regex, no ignore-case, no glob/type filter, no `.gitignore`, includes dotfiles and `.git`. First match per line only; `line` and `byte_column` are 1-based; NO matched text returned. Reads each file up to remaining 32 MiB total budget (`budget`, 405-410); a file cut by the budget sets `truncated`; non-UTF-8 files (whole buffer) are skipped silently (411-413). Depth > 32 => skipped and `truncated` (398-401). Stops at 500 hits or 4096 entries scanned. Unordered. Symlinks/special files skipped. CRLF: `str::lines()` strips `\r\n`, so columns are unaffected. |

Unspecified in Beyond-native: no delete, mkdir, rename/move, copy, chmod/chown, truncate, append, symlink create, watch/events, ranged read, conditional write, recursive list/glob, multi-file/archive transfer. `capabilities.files` enumerates exactly read, write, stat, list, search.

Doc surface (guide.md:606-633): "Search returns the first literal match per line in UTF-8 files... Both skip symlinks and special files... Results are unordered." "After a complete upload the guest atomically replaces the destination with a new private file. It does not preserve permissions or ownership."

---------------------------------------------------------------------------
## 2. ShellFs / FsBackend operations (ai repo)

Shape: `FsBackend` trait (`sandbox/src/fs.rs:266-348`) = search, stat, read_bytes, write_bytes, write_if_unchanged, create_dir_all, list_dir, glob, world. Implementations: `ShellFs` (shell.rs:346, re-exported `Files`, lib.rs:23), `LocalFs` (agent/src/tools/fs/local.rs:76), `BundleFs` (agent/src/bundle.rs:554), test doubles. Errors: `FsError::{InvalidQuery, Backend(msg)}` (fs.rs:145-150); ShellFs error text mimics std (`No such file or directory (os error 2)` etc., shell.rs:1403+) and the kind (not_found, permission_denied, ...) is classified from text per FILES-OVER-EXEC.md section 3.3. Paths are never put in shell strings (argv or positional params to fixed scripts, shell.rs:15-21). Default per-command timeout 120 s (shell.rs:57). Probed once: `rg`, `grep -Z`, `find -printf`, `dd skip_bytes/base64 -w0` (shell.rs:66-72); a target without dd/base64 flags refuses reads loudly (518-524). Paths are NOT contained: absolute, `..`, symlinks all work as the exec user allows (no root jail in ShellFs; root-joining is done by the tool layer).

| Op | Semantics (file:line) |
|---|---|
| `stat(path) -> Option<Meta{kind,len,mtime,writable}>` | One `sh` script (shell.rs:1350-1367): `[ -e ]` miss => `Ok(None)`; kind File/Dir/Other(FIFO, socket, device); follows symlinks (`stat -L`); `writable` = real `[ -w ]` for the exec user; mtime with nanoseconds. Timeout/other exit => Err (never read as absent) (486-515). No mode bits, owner, symlink-ness. |
| `read_bytes(path, offset, max)` | Byte window, any offset (dd `iflag=skip_bytes,count_bytes`), base64 over exec in 96 KiB raw chunks per command (READ_CHUNK shell.rs:73); short chunk = EOF; offset past EOF or max 0 => empty; missing => error (guarded, never empty) ; directory => "Is a directory (os error 21)"; unreadable => "Permission denied (os error 13)"; follows symlinks; no snapshot across chunks (518-575; spec 5.2). No total size cap in backend. |
| `write_bytes(path, bytes)` | Whole-file replace, atomic: `.tmp.<16 hex>` beside target, size-checked, `mv -f` (shell.rs:577, 1534-1552, `resolve_target!` 1415+). Contract (fs.rs:286-299): atomic; EXISTING MODE PRESERVED (`chmod --reference`, busybox fallback); symlinks written THROUGH (up to 40 hops, dangling target created; ELOOP past 40); target dir => "Is a directory"; missing parent => "parent directory D does not exist: No such file or directory (os error 2)"; unwritable existing target refused by `[ -w ]` (mode 0200 file is replaceable); new file default umask mode; content over stdin (`run_with_stdin`), size verified, temp cleaned on failure plus compensating `REMOVE_TEMP_SCRIPT` (257-293). No append. |
| `write_if_unchanged(path, bytes, expected_mtime)` | CAS on mtime: stat then write (two round trips, wider race than LocalFs, shell.rs:581-598). Returns `false` and writes nothing on mismatch. Used by `edit`. |
| `create_dir_all(path)` | `mkdir -p -- path`; ok if exists (shell.rs:600-619). |
| `list_dir(path, cap, include_hidden)` | `find -H path -mindepth 1 -maxdepth 1 -printf '%Y\t%s\t%f\0'` (621-): follows symlinks for type (link to dir lists as dir; broken link skipped), name only, size included; hidden (`.`-prefixed) filtered BEFORE the cap; unsorted at backend. Busybox: two `find` passes, `len` = 0. Non-dir/missing => error. Tool-level: `ls` default limit 500, HARD_CAP 10,000, dirs first, Unicode-collation sort (agent ls.rs:30,41,49-52,190); MCP `list_dir` default 1000, sorted by name (sandbox-mcp server.rs:1020-1040). |
| `glob(GlobQuery)` | Enumerates with `rg --files --null --hidden --glob '!.git'` (+`--no-require-git` outside a repo) plus `find` for symlinks/empty dirs, or `find -printf` on grep rungs (shell.rs:725-930); glob match runs host-side with `globset` (same as LocalFs; supports `**`, classes, case-insensitive); matches directories too (rendered with trailing `/`); `basename_only` when pattern has no `/`; sorted, trimmed to limit; `.git` never listed unless root is inside it; HARD_CAP 10,000 (fs.rs:32); `.gitignore` honored only on the rg rung. Tool `find` default limit 1000 (find.rs:26). |
| `search(SearchQuery)` | Engine ladder: `rg` (regex crate, `.gitignore`, hidden included, binary skipped, `--crlf`, `--column`) > GNU `grep -rnZIE` (no `.gitignore`, ERE dialect, `-b` for column windowing) > busybox `grep -rn` (no -Z/-I/--include: paths with `:` ambiguous, binaries not skipped, glob applied host-side) (shell.rs:105-115, 360-484, 1690-1805). Options: regex or `literal`, `ignore_case`, glob include or `!` exclude, `before`/`after` context (clamped to 100, fs.rs:36), `limit` (tool default 100, grep.rs:28; hard cap 10,000 before bail, fs.rs:32). Root may be a file or a dir. `.git` never searched (flag + host-side `is_under_git_dir` filter, fs.rs:242) unless root is inside `.git`. Post-processing shared by all backends (fs.rs:563-590): sort by `(path,line)`, limit counts matches only, drop dangling trailing context, `truncated` = more matches than limit or engine stopped early or output capture cut (`result.truncated`). Text: `trim_eol` strips `\n`, trailing `\r` and every embedded `\r` (fs.rs:398); `clip` at 500 CHARS with `… [truncated]` suffix, match lines windowed around first match `… <window> … [truncated; columns A-B of N]` (fs.rs:27,418-520). Returns hits `{path,line,text,is_match}` plus `first_error` note (unreadable paths, excluded/skipped dirs, grep without gitignore). Bad regex/glob => `InvalidQuery`; missing root => Backend error; timeout => Backend error. |
| bulk upload/download (not FsBackend) | `sandbox/src/bulk.rs` (`upload` 414, `upload_chunked` 423, `download` 598, `extract` 696): tar over exec, tree copy with permission bits (0o777), file mtimes, symlinks as links, no ownership; chunk 16 MiB, timeout 600 s, no total size limit; absolute remote path required; `/` refused as dest (spec 5.8). Local-side extraction rejects unsafe members. Not a single-file read/write path. |

Tool layer on top of FsBackend (agent/src/tools; semantics a REST parity test would also meet):
- `read` (read.rs): 1-based LINE `offset`, `limit` (default/ceiling 2000 lines, :35), per-line cap 4000 bytes (:47), output cap 50 KiB (`DEFAULT_MAX_BYTES`, output.rs:24), streams 1 MiB chunks (:496), counts total lines up to 64 MiB (:501), images sniffed + resized (≤2000 px, ≤4.5 MiB base64), UTF-16 decoded, NUL in first 8 KB => "binary file, N bytes - not shown" (:416-423), FIFO/device refused before open. Past-EOF offset => explicit error text.
- `write` (write.rs): refuse kind Other and unwritable (stat first), keep UTF-16 encoding+BOM if file was UTF-16, `create_dir_all(parent)` then `write_bytes`; reports "wrote N bytes".
- `edit` (edit.rs): stat (kind/writable/mtime baseline) then read whole file (cap 64 MiB, :28), exact then NFKC-normalized fuzzy match, unique match unless `replace_all`, multi-edit/multi-file, CRLF/BOM preserved, then `write_if_unchanged` on the pre-read mtime (:305).
- `grep` / `find` / `ls`: wrappers over search / glob / list_dir described above (defaults 100 / 1000 / 500).
- MCP file tools (sandbox-mcp server.rs:612-): `read_file` (byte window, default 131072 B, utf8 or base64, `eof`, `next_offset`), `write_file` (`content` or `content_base64`, `create_parents` default true, `create_only`, `if_unchanged_since`, keeps mode), `edit_file`, `list_dir`, `stat` (exists:false for missing), `search`, `mkdir`, `upload`, `download`. Not present: delete, move, chmod, append, watch.
- Execution context: ShellFs runs commands through the `CommandRunner` (HTTP execd in production); FILES-OVER-EXEC.md section 5.9 says `remove` and `glob` are "not specified": surfaces use raw exec (`rm -rf --`).

---------------------------------------------------------------------------
## 3. Gap matrix (Y = yes, P = partial, N = no)

| File job | Beyond-native | ShellFs / FsBackend | Notes |
|---|---|---|---|
| Read whole file (bytes) | Y (<=32 MiB, 1 request, raw octet-stream) | Y (chunked, base64 via exec, no cap) | |
| Read range / offset (bytes) | N | Y (`read_bytes` offset+max; MCP `read_file`) | |
| Read range (lines) | N | Y at tool level (`read` offset/limit) | tool, not backend |
| Write / create (replace whole) | Y (PUT, parent must exist, <=32 MiB) | Y (`write_bytes`; tool creates parents) | |
| Overwrite existing | Y (mode/owner NOT preserved) | Y (mode preserved, through symlinks) | |
| Create-only (no clobber) | N | P (MCP `create_only`; not in the trait) | |
| Conditional write (CAS) | N | Y (`write_if_unchanged`, mtime) | |
| Append | N | N | would need read+write or exec `>>` |
| mkdir (-p) | N (and PUT needs the parent) | Y (`create_dir_all`, MCP `mkdir`) | |
| Delete file / dir | N | N (raw exec only: `rm -rf --`, spec 5.9) | neither |
| Rename / move | N | N (raw exec `mv`) | neither |
| Copy | N | N | neither (bulk upload/download copies client<->sandbox only) |
| Stat | Y (kind, size_bytes) | Y (kind incl. Other, len, mtime, writable) | neither returns mode/owner/symlink target |
| Exists check | P (404 on stat) | Y (`Ok(None)`; MCP `exists:false`) | |
| List dir (immediate) | Y (<=500, unordered, no hidden filter) | Y (cap, hidden filter, sorted at tool) | |
| Recursive list / glob | N | Y (`glob`, `.gitignore`-aware on rg) | |
| Search content | P (literal, first match/line, no text, no context) | Y (regex/literal, glob, ignore-case, context, text, sorted) | |
| Edit / string replace | N | Y at tool level (read + `write_if_unchanged`) | not a backend op |
| Upload large binary | P (<=32 MiB single PUT, buffered in RAM) | P (stdin write; bulk tar upload for trees, 16 MiB chunks, no size limit) | neither streams a >32 MiB single file with resume |
| Download large binary | P (<=32 MiB single GET) | Y (`read_bytes` windows; bulk tar download) | no HTTP range, no resume in Beyond |
| Permissions / mode (set) | N | N (preserved on overwrite; tar preserves bits) | no chmod/chown anywhere |
| Permissions / mode (read) | N | P (`writable` bool only) | |
| Symlink create / readlink | N | N | |
| Truncate | N | N | |
| Watch / events | N | N | |
| Capability discovery | Y (`/capabilities`) | Y (probe: rg/grep_null/find_printf/read_window) | |
| Path containment (root jail) | Y (fd-anchored, no `..`, no abs, no symlinks) | N (any path; jail is a tool-layer concern) | |

Jobs NEITHER implementation covers: delete, rename/move, copy, append, chmod/chown (set mode/owner), symlink create/readlink, truncate, watch. (mkdir is ShellFs only; ranged read, recursive list/glob, regex search, edit are ShellFs only; Beyond-native has nothing ShellFs lacks except path containment and capabilities endpoint.)

---------------------------------------------------------------------------
## 4. Behavior differences for the same job (parity test candidates)

Read
1. Missing file: Beyond 404 `{"error":"not_found"}`; ShellFs error text `No such file or directory (os error 2)` (kind not_found). Directory: Beyond 400 `invalid_path`; ShellFs "Is a directory (os error 21)". Unreadable: 403 vs "Permission denied (os error 13)" (Beyond runs as root, so only the edge/other uid case differs).
2. Symlink as final component: Beyond 400 (O_NOFOLLOW); ShellFs follows it; broken link => not_found. Symlink as an intermediate directory: Beyond 400; ShellFs follows.
3. Absolute path and `..`: Beyond 400 for both (`invalid_path`); ShellFs accepts both with no jail.
4. FIFO/socket/device: Beyond 400 (opened O_NONBLOCK then rejected); ShellFs `stat` says Other, tool refuses; raw `read_bytes` on a FIFO would block to timeout (spec 5.2).
5. Size: Beyond 413 over 32 MiB; ShellFs no cap (read tool caps images 64 MiB, edit 64 MiB).
6. Range: Beyond has none (whole file or error); ShellFs windows. Offset past EOF / max 0 => empty bytes on ShellFs; no Beyond equivalent.
7. Encoding: Beyond raw bytes exactly; ShellFs `read` tool decodes UTF-16, strips BOM, renders line numbers, truncates at 2000 lines/50 KiB/4000 B per line, reports NUL files as "binary"; `read_file` MCP returns utf8-or-base64 JSON. Raw-byte parity applies only to `read_bytes`.
8. Empty `path` value or one containing NUL/U+FFFD or >4096: Beyond 400 `invalid_parameter`; ShellFs passes it to the shell.

Write
9. Missing parent: Beyond 404 not_found; ShellFs backend errors "parent directory D does not exist ... (os error 2)" but the `write` tool and MCP (create_parents default) mkdir -p first.
10. Existing file mode/ownership: Beyond result is a new 0600 root-owned file (a 0755 script loses +x); ShellFs preserves mode exactly (`copy_mode!`). Biggest semantic divergence.
11. Target is a symlink: Beyond 400 `invalid_path`, nothing written; ShellFs writes through the link and keeps the link.
12. Target is a directory: Beyond 400; ShellFs "Is a directory (os error 21)", no stray temp.
13. Target unwritable: Beyond (root) overwrites regardless of mode; ShellFs refuses via `[ -w ]` as the exec user.
14. Size: Beyond 413 > 32 MiB (also early on Content-Length); ShellFs unbounded in backend.
15. Atomicity: both temp+rename; temp name `.tmp.<16hex>` (ShellFs, visible in the dir during write) vs anonymous tempfile (Beyond); ShellFs verifies byte count before `mv`, Beyond verifies Content-Length and h2 end-of-stream. Interrupted upload leaves old file intact in both.
16. Response: Beyond returns `FileInfo` JSON (200 for create and replace); ShellFs returns `()`; tools print "wrote N bytes".
17. Content type: Beyond requires `application/octet-stream` (415 otherwise); ShellFs content comes as text or base64 at MCP level.
18. Conditional write / create-only: ShellFs only.
19. Concurrency: Beyond 2 slots then 503 `busy`; ShellFs bounded only by exec capacity.

Stat
20. Missing: Beyond 404; ShellFs `Ok(None)` (MCP `exists:false`, 200).
21. Shape: Beyond `{path, kind: file|directory, size_bytes}`; ShellFs `{kind: File|Dir|Other, len, mtime, writable}`. Beyond has no mtime/writable; ShellFs has no `path` echo. Symlink: Beyond 400, ShellFs follows (`stat -L`). Special file: Beyond 400, ShellFs kind Other. Dir size: both report the filesystem's number (not recursive).

List
22. Entry naming: Beyond `path` = request path + `/` + name (`./x` for `.`), ShellFs `name` only.
23. Hidden files: Beyond always includes; ShellFs excludes unless `include_hidden`/`all`.
24. Symlinks: Beyond skips every symlink (even to dirs); ShellFs follows (link to dir = dir, broken link skipped).
25. Special files: Beyond skips; ShellFs lists as `Other` (MCP `other`).
26. Ordering: Beyond unordered; ShellFs backend unordered, `ls` tool dirs-first with collation key, MCP by byte-order name.
27. Limits: Beyond 500 hard (+ 4096 entries scanned), `truncated:true`; ShellFs `ls` 500 default, 10,000 hard, MCP 1000 default; limit is caller-settable on ShellFs, fixed on Beyond.
28. Failure on one bad child: Beyond aborts the whole list with that child's status; ShellFs find prints what it can (exit != 0 with stdout non-empty still returns entries).
29. Non-UTF-8 names: Beyond skips + truncated; ShellFs lossy-decodes (U+FFFD).

Search
30. Pattern: Beyond literal only; ShellFs regex (default) or literal; ignore-case, glob, context only on ShellFs.
31. Output: Beyond `{path, line, byte_column}` (no text, 1-based byte column); ShellFs `{path, line, text, is_match}` (text trimmed of CR, clipped at 500 chars, no column reported to the caller).
32. Ordering: Beyond unordered; ShellFs sorted by (path, line).
33. Ignore rules: Beyond ignores nothing (searches `.git`, `node_modules`, dotfiles); ShellFs on rg honors `.gitignore`, skips `.git`, skips binary files; on POSIX grep no `.gitignore`; busybox does not skip binary.
34. Per-line matches: Beyond one hit per line (first match); rg also one record per matching line; context lines exist only on ShellFs.
35. Limits: Beyond 500 hits / 4096 entries / depth 32 / 32 MiB scanned (all => `truncated`); ShellFs `limit` default 100, hard stop 10,000, per-command 120 s timeout, output capture truncation => `truncated`.
36. Non-UTF-8 files: Beyond skips silently; rg searches (lossy as binary-skip semantics), grep -I skips binary.
37. Root as a regular file: Beyond 400; ShellFs searches that file.
38. Missing root: Beyond 404; ShellFs Backend error with the engine's text.
39. Symlinks: Beyond skips all; rg skips by default (no `-L`), grep -r skips symlinks encountered during recursion but follows a symlinked root.
40. Bad pattern: not applicable on Beyond (literal); ShellFs `InvalidQuery("bad regex: ...")`.

Missing on both sides (would need new REST + ShellFs/exec backing and new parity cases): delete, move/rename, copy, append, set-mode, symlink ops, truncate, watch.

Notes for the REST design:
- Beyond-native reads and writes are strictly whole-file and capped at 32 MiB; ShellFs semantics (range read, mode-preserving write, CAS, mkdir, glob, regex search) are a superset for most jobs, but Beyond's containment (no abs, no `..`, no symlinks) is the stricter guarantee and ShellFs has none.
- ShellFs `write` preserving mode and following symlinks directly contradicts Beyond PUT's 0600/refuse-symlink behavior; a unified REST API must pick one (this is the main trade-off to take to team-lead).
- Beyond's openapi `FileError` doc lists 400/401/403/404/405/413/415/500/503 (`busy`, `unavailable`); ShellFs error kinds (not_found, permission_denied, is_directory, conflict, invalid_query, io, protocol) come from FILES-OVER-EXEC.md section 3 and have no HTTP status mapping today.
