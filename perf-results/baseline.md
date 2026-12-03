# serve_latency baseline of record

- Instance: AWS c8i.4xlarge (16 vCPU, spot, dedicated to this run; loadavg 2.2 at start, 0.8 at end)
- Base: origin/main 8b70f2d1 (agent built `--release`); harness: perf/serve-latency b3f0a000
- Mode: A=B, the same binary copied twice, interleaved, 30 iterations per scenario, concurrency 1 (`ai-bench-aws.sh --aa`)
- Because A and B are the same binary, the B/A ratios below ARE the noise floor.

## Noise floor (B/A of identical binaries, 14 tables)

- p50: 0.945 to 1.009 for every latency scenario except `stream` (WebSocket) p50 0.771 and `stream` (stdout) p50 1.077.
- p95: 0.94 to 1.06 for most; the small-N warm resume tails are wider (resume_warm N=20 0.815, N=200 1.148) because the p95 of 30 samples at 1-10 ms is a single outlier.
- agent CPU/op: 1.000 everywhere except resume_warm N=2000 (0.990), turn_at_n N=2000 (0.752, one 10 ms tick of quantization on a 1.0 vs 1.33 ms mean), and stream (0.914 WS, 1.053 stdout).
- Rule of thumb: a change is beyond noise only if p50 B/A leaves 0.95..1.05, p95 B/A leaves 0.85..1.15 (0.94..1.06 for N>=200 scenarios), or CPU/op moves by more than one tick (10 ms / ops).
- The WebSocket `stream` per-delta p50 (0.4 ms) and `deltas/s p50` (195k vs 45k) are bimodal and burst-dependent: do not use them as a metric. Use per-delta p95, agent cpu us/delta and the stdout variant.
- CPU/op is `/proc` utime+stime in 10 ms ticks over 30 ops: values like 1.00 and 1.33 are quantized.

## serve_latency

bins: A=/home/ubuntu/bin/A B=/home/ubuntu/bin/B iters: 30 nproc: 16 loadavg(1m) start: 2.23

### open_new: connect -> `ready` frame (new session id, live process)

| bin | n  | p50 ms | p95 ms | p99 ms | agent cpu ms/op | rss MiB |
| --- | -- | ------ | ------ | ------ | --------------- | ------- |
| A   | 30 | 8.31   | 8.88   | 8.97   | 1.00            | 35.4    |
| B   | 30 | 8.34   | 9.12   | 9.34   | 1.00            | 32.6    |

### ttft_overhead (WebSocket): prompt sent -> first text delta at the client (mock streams its first byte immediately)

| bin | n  | p50 ms | p95 ms | p99 ms | turn-done p50 ms | turn-done p95 ms | agent cpu ms/turn |
| --- | -- | ------ | ------ | ------ | ---------------- | ---------------- | ----------------- |
| A   | 30 | 4.74   | 5.39   | 5.78   | 8.47             | 9.48             | 1.00              |
| B   | 30 | 4.74   | 5.46   | 5.48   | 8.32             | 9.14             | 1.00              |

### ttft_overhead (stdout NDJSON): prompt sent -> first text delta at the client (mock streams its first byte immediately)

| bin | n  | p50 ms | p95 ms | p99 ms | turn-done p50 ms | turn-done p95 ms | agent cpu ms/turn |
| --- | -- | ------ | ------ | ------ | ---------------- | ---------------- | ----------------- |
| A   | 30 | 5.23   | 6.07   | 6.21   | 8.80             | 9.75             | 1.33              |
| B   | 30 | 5.15   | 5.83   | 6.19   | 8.55             | 9.61             | 1.33              |

### stream (WebSocket): 2000 deltas/turn as fast as the mock writes; per-delta = mock write -> client read

| bin | n     | p50 ms | p95 ms | p99 ms | deltas/s p50 | agent cpu us/delta | turn-end after last delta p50 ms |
| --- | ----- | ------ | ------ | ------ | ------------ | ------------------ | -------------------------------- |
| A   | 60000 | 0.48   | 40.13  | 40.79  | 195492       | 3.5                | 0.01                             |
| B   | 60000 | 0.37   | 40.28  | 40.87  | 45501        | 3.2                | 0.01                             |

### stream (stdout NDJSON): 2000 deltas/turn as fast as the mock writes; per-delta = mock write -> client read

| bin | n     | p50 ms | p95 ms | p99 ms | deltas/s p50 | agent cpu us/delta | turn-end after last delta p50 ms |
| --- | ----- | ------ | ------ | ------ | ------------ | ------------------ | -------------------------------- |
| A   | 60000 | 39.52  | 76.42  | 85.52  | 24316        | 41.8               | 0.26                             |
| B   | 60000 | 42.55  | 81.23  | 88.88  | 22691        | 44.0               | 0.27                             |

### resume_cold N=20 turns (80 msgs): connect -> `ready`, then a second attach -> `catchup` (fresh process, warm page cache); the p50/p95/p99 columns are the total

| bin | n  | p50 ms | p95 ms | p99 ms | ready p50 ms | 2nd attach->catchup p50 ms | agent cpu ms/op | proc spawn->listen p50 ms | rss MiB |
| --- | -- | ------ | ------ | ------ | ------------ | -------------------------- | --------------- | ------------------------- | ------- |
| A   | 30 | 5.15   | 6.00   | 6.22   | 3.68         | 1.48                       | 0.00            | 5.3                       | 44      |
| B   | 30 | 5.07   | 6.08   | 6.29   | 3.65         | 1.45                       | 0.00            | 5.2                       | 44      |

### resume_cold N=200 turns (800 msgs): connect -> `ready`, then a second attach -> `catchup` (fresh process, warm page cache); the p50/p95/p99 columns are the total

| bin | n  | p50 ms | p95 ms | p99 ms | ready p50 ms | 2nd attach->catchup p50 ms | agent cpu ms/op | proc spawn->listen p50 ms | rss MiB |
| --- | -- | ------ | ------ | ------ | ------------ | -------------------------- | --------------- | ------------------------- | ------- |
| A   | 30 | 16.64  | 18.41  | 18.67  | 8.53         | 7.89                       | 8.00            | 5.4                       | 62      |
| B   | 30 | 16.33  | 18.25  | 18.43  | 8.55         | 7.78                       | 8.00            | 5.3                       | 62      |

### resume_cold N=2000 turns (8000 msgs): connect -> `ready`, then a second attach -> `catchup` (fresh process, warm page cache); the p50/p95/p99 columns are the total

| bin | n  | p50 ms | p95 ms | p99 ms | ready p50 ms | 2nd attach->catchup p50 ms | agent cpu ms/op | proc spawn->listen p50 ms | rss MiB |
| --- | -- | ------ | ------ | ------ | ------------ | -------------------------- | --------------- | ------------------------- | ------- |
| A   | 30 | 121.78 | 142.88 | 150.27 | 55.48        | 66.56                      | 115.67          | 5.5                       | 212     |
| B   | 30 | 122.40 | 142.31 | 146.50 | 54.96        | 67.44                      | 115.67          | 5.4                       | 212     |

### resume_warm N=20 turns: reattach to a live session, connect -> catchup

| bin | n  | p50 ms | p95 ms | p99 ms | agent cpu ms/op | rss MiB |
| --- | -- | ------ | ------ | ------ | --------------- | ------- |
| A   | 30 | 1.07   | 1.62   | 1.63   | 1.00            | 41      |
| B   | 30 | 1.07   | 1.32   | 1.68   | 1.00            | 43      |

### resume_warm N=200 turns: reattach to a live session, connect -> catchup

| bin | n  | p50 ms | p95 ms | p99 ms | agent cpu ms/op | rss MiB |
| --- | -- | ------ | ------ | ------ | --------------- | ------- |
| A   | 30 | 5.38   | 8.53   | 9.69   | 5.33            | 61      |
| B   | 30 | 5.37   | 9.79   | 10.27  | 5.33            | 62      |

### resume_warm N=2000 turns: reattach to a live session, connect -> catchup

| bin | n  | p50 ms | p95 ms | p99 ms | agent cpu ms/op | rss MiB |
| --- | -- | ------ | ------ | ------ | --------------- | ------- |
| A   | 30 | 66.80  | 83.90  | 84.31  | 64.67           | 205     |
| B   | 30 | 65.37  | 79.21  | 94.22  | 64.00           | 206     |

### turn_at_n N=20 turns: prompt -> turn done on a live session at N turns (--no-compaction)

| bin | n  | p50 ms | p95 ms | p99 ms | ttft p50 ms | ttft p95 ms | agent cpu ms/turn | rss MiB | request KiB |
| --- | -- | ------ | ------ | ------ | ----------- | ----------- | ----------------- | ------- | ----------- |
| A   | 30 | 8.91   | 10.32  | 10.39  | 5.15        | 6.45        | 1.00              | 42      | 227         |
| B   | 30 | 8.99   | 9.68   | 9.75   | 5.24        | 5.68        | 1.00              | 42      | 227         |

### turn_at_n N=200 turns: prompt -> turn done on a live session at N turns (--no-compaction)

| bin | n  | p50 ms | p95 ms | p99 ms | ttft p50 ms | ttft p95 ms | agent cpu ms/turn | rss MiB | request KiB |
| --- | -- | ------ | ------ | ------ | ----------- | ----------- | ----------------- | ------- | ----------- |
| A   | 30 | 9.55   | 10.20  | 10.31  | 5.76        | 6.22        | 1.33              | 56      | 105         |
| B   | 30 | 9.39   | 10.00  | 10.61  | 5.66        | 5.97        | 1.33              | 57      | 105         |

### turn_at_n N=2000 turns: prompt -> turn done on a live session at N turns (--no-compaction)

| bin | n  | p50 ms | p95 ms | p99 ms | ttft p50 ms | ttft p95 ms | agent cpu ms/turn | rss MiB | request KiB |
| --- | -- | ------ | ------ | ------ | ----------- | ----------- | ----------------- | ------- | ----------- |
| A   | 30 | 5.50   | 7.81   | 8.31   | 3.41        | 4.75        | 1.33              | 87      | 138         |
| B   | 30 | 5.20   | 8.05   | 8.50   | 3.47        | 4.83        | 1.00              | 87      | 138         |

loadavg(1m) end: 0.82

## B/A ratios

### open_new: connect -> `ready` frame (new session id, live process)

| metric          | A    | B    | B/A   |
| --------------- | ---- | ---- | ----- |
| p50 ms          | 8.31 | 8.34 | 1.004 |
| p95 ms          | 8.88 | 9.12 | 1.027 |
| p99 ms          | 8.97 | 9.34 | 1.041 |
| agent cpu ms/op | 1    | 1    | 1.000 |
| rss MiB         | 35.4 | 32.6 | 0.921 |

### ttft_overhead (WebSocket): prompt sent -> first text delta at the client (mock streams its first byte immediately)

| metric            | A    | B    | B/A   |
| ----------------- | ---- | ---- | ----- |
| p50 ms            | 4.74 | 4.74 | 1.000 |
| p95 ms            | 5.39 | 5.46 | 1.013 |
| p99 ms            | 5.78 | 5.48 | 0.948 |
| turn-done p50 ms  | 8.47 | 8.32 | 0.982 |
| turn-done p95 ms  | 9.48 | 9.14 | 0.964 |
| agent cpu ms/turn | 1    | 1    | 1.000 |

### ttft_overhead (stdout NDJSON): prompt sent -> first text delta at the client (mock streams its first byte immediately)

| metric            | A    | B    | B/A   |
| ----------------- | ---- | ---- | ----- |
| p50 ms            | 5.23 | 5.15 | 0.985 |
| p95 ms            | 6.07 | 5.83 | 0.960 |
| p99 ms            | 6.21 | 6.19 | 0.997 |
| turn-done p50 ms  | 8.8  | 8.55 | 0.972 |
| turn-done p95 ms  | 9.75 | 9.61 | 0.986 |
| agent cpu ms/turn | 1.33 | 1.33 | 1.000 |

### stream (WebSocket): 2000 deltas/turn as fast as the mock writes; per-delta = mock write -> client read

| metric                           | A      | B     | B/A   |
| -------------------------------- | ------ | ----- | ----- |
| p50 ms                           | 0.48   | 0.37  | 0.771 |
| p95 ms                           | 40.13  | 40.28 | 1.004 |
| p99 ms                           | 40.79  | 40.87 | 1.002 |
| deltas/s p50                     | 195492 | 45501 | 0.233 |
| agent cpu us/delta               | 3.5    | 3.2   | 0.914 |
| turn-end after last delta p50 ms | 0.01   | 0.01  | 1.000 |

### stream (stdout NDJSON): 2000 deltas/turn as fast as the mock writes; per-delta = mock write -> client read

| metric                           | A     | B     | B/A   |
| -------------------------------- | ----- | ----- | ----- |
| p50 ms                           | 39.52 | 42.55 | 1.077 |
| p95 ms                           | 76.42 | 81.23 | 1.063 |
| p99 ms                           | 85.52 | 88.88 | 1.039 |
| deltas/s p50                     | 24316 | 22691 | 0.933 |
| agent cpu us/delta               | 41.8  | 44    | 1.053 |
| turn-end after last delta p50 ms | 0.26  | 0.27  | 1.038 |

### resume_cold N=20 turns (80 msgs): connect -> `ready`, then a second attach -> `catchup` (fresh process, warm page cache); the p50/p95/p99 columns are the total

| metric                     | A    | B    | B/A   |
| -------------------------- | ---- | ---- | ----- |
| p50 ms                     | 5.15 | 5.07 | 0.984 |
| p95 ms                     | 6    | 6.08 | 1.013 |
| p99 ms                     | 6.22 | 6.29 | 1.011 |
| ready p50 ms               | 3.68 | 3.65 | 0.992 |
| 2nd attach->catchup p50 ms | 1.48 | 1.45 | 0.980 |
| agent cpu ms/op            | 0    | 0    | nan   |
| proc spawn->listen p50 ms  | 5.3  | 5.2  | 0.981 |
| rss MiB                    | 44   | 44   | 1.000 |

### resume_cold N=200 turns (800 msgs): connect -> `ready`, then a second attach -> `catchup` (fresh process, warm page cache); the p50/p95/p99 columns are the total

| metric                     | A     | B     | B/A   |
| -------------------------- | ----- | ----- | ----- |
| p50 ms                     | 16.64 | 16.33 | 0.981 |
| p95 ms                     | 18.41 | 18.25 | 0.991 |
| p99 ms                     | 18.67 | 18.43 | 0.987 |
| ready p50 ms               | 8.53  | 8.55  | 1.002 |
| 2nd attach->catchup p50 ms | 7.89  | 7.78  | 0.986 |
| agent cpu ms/op            | 8     | 8     | 1.000 |
| proc spawn->listen p50 ms  | 5.4   | 5.3   | 0.981 |
| rss MiB                    | 62    | 62    | 1.000 |

### resume_cold N=2000 turns (8000 msgs): connect -> `ready`, then a second attach -> `catchup` (fresh process, warm page cache); the p50/p95/p99 columns are the total

| metric                     | A      | B      | B/A   |
| -------------------------- | ------ | ------ | ----- |
| p50 ms                     | 121.78 | 122.4  | 1.005 |
| p95 ms                     | 142.88 | 142.31 | 0.996 |
| p99 ms                     | 150.27 | 146.5  | 0.975 |
| ready p50 ms               | 55.48  | 54.96  | 0.991 |
| 2nd attach->catchup p50 ms | 66.56  | 67.44  | 1.013 |
| agent cpu ms/op            | 115.67 | 115.67 | 1.000 |
| proc spawn->listen p50 ms  | 5.5    | 5.4    | 0.982 |
| rss MiB                    | 212    | 212    | 1.000 |

### resume_warm N=20 turns: reattach to a live session, connect -> catchup

| metric          | A    | B    | B/A   |
| --------------- | ---- | ---- | ----- |
| p50 ms          | 1.07 | 1.07 | 1.000 |
| p95 ms          | 1.62 | 1.32 | 0.815 |
| p99 ms          | 1.63 | 1.68 | 1.031 |
| agent cpu ms/op | 1    | 1    | 1.000 |
| rss MiB         | 41   | 43   | 1.049 |

### resume_warm N=200 turns: reattach to a live session, connect -> catchup

| metric          | A    | B     | B/A   |
| --------------- | ---- | ----- | ----- |
| p50 ms          | 5.38 | 5.37  | 0.998 |
| p95 ms          | 8.53 | 9.79  | 1.148 |
| p99 ms          | 9.69 | 10.27 | 1.060 |
| agent cpu ms/op | 5.33 | 5.33  | 1.000 |
| rss MiB         | 61   | 62    | 1.016 |

### resume_warm N=2000 turns: reattach to a live session, connect -> catchup

| metric          | A     | B     | B/A   |
| --------------- | ----- | ----- | ----- |
| p50 ms          | 66.8  | 65.37 | 0.979 |
| p95 ms          | 83.9  | 79.21 | 0.944 |
| p99 ms          | 84.31 | 94.22 | 1.118 |
| agent cpu ms/op | 64.67 | 64    | 0.990 |
| rss MiB         | 205   | 206   | 1.005 |

### turn_at_n N=20 turns: prompt -> turn done on a live session at N turns (--no-compaction)

| metric            | A     | B    | B/A   |
| ----------------- | ----- | ---- | ----- |
| p50 ms            | 8.91  | 8.99 | 1.009 |
| p95 ms            | 10.32 | 9.68 | 0.938 |
| p99 ms            | 10.39 | 9.75 | 0.938 |
| ttft p50 ms       | 5.15  | 5.24 | 1.017 |
| ttft p95 ms       | 6.45  | 5.68 | 0.881 |
| agent cpu ms/turn | 1     | 1    | 1.000 |
| rss MiB           | 42    | 42   | 1.000 |
| request KiB       | 227   | 227  | 1.000 |

### turn_at_n N=200 turns: prompt -> turn done on a live session at N turns (--no-compaction)

| metric            | A     | B     | B/A   |
| ----------------- | ----- | ----- | ----- |
| p50 ms            | 9.55  | 9.39  | 0.983 |
| p95 ms            | 10.2  | 10    | 0.980 |
| p99 ms            | 10.31 | 10.61 | 1.029 |
| ttft p50 ms       | 5.76  | 5.66  | 0.983 |
| ttft p95 ms       | 6.22  | 5.97  | 0.960 |
| agent cpu ms/turn | 1.33  | 1.33  | 1.000 |
| rss MiB           | 56    | 57    | 1.018 |
| request KiB       | 105   | 105   | 1.000 |

### turn_at_n N=2000 turns: prompt -> turn done on a live session at N turns (--no-compaction)

| metric            | A    | B    | B/A   |
| ----------------- | ---- | ---- | ----- |
| p50 ms            | 5.5  | 5.2  | 0.945 |
| p95 ms            | 7.81 | 8.05 | 1.031 |
| p99 ms            | 8.31 | 8.5  | 1.023 |
| ttft p50 ms       | 3.41 | 3.47 | 1.018 |
| ttft p95 ms       | 4.75 | 4.83 | 1.017 |
| agent cpu ms/turn | 1.33 | 1    | 0.752 |
| rss MiB           | 87   | 87   | 1.000 |
| request KiB       | 138  | 138  | 1.000 |

## Spread of B/A per scenario

| scenario                 | p50 B/A | p95 B/A | agent cpu B/A |
| ------------------------ | ------- | ------- | ------------- |
| open_new                 | 1.004   | 1.027   | 1.000         |
| ttft_overhead            | 1.000   | 1.013   | 1.000         |
| ttft_overhead            | 0.985   | 0.960   | 1.000         |
| stream                   | 0.771   | 1.004   | 0.914         |
| stream                   | 1.077   | 1.063   | 1.053         |
| resume_cold N=20 turns   | 0.984   | 1.013   | nan           |
| resume_cold N=200 turns  | 0.981   | 0.991   | 1.000         |
| resume_cold N=2000 turns | 1.005   | 0.996   | 1.000         |
| resume_warm N=20 turns   | 1.000   | 0.815   | 1.000         |
| resume_warm N=200 turns  | 0.998   | 1.148   | 1.000         |
| resume_warm N=2000 turns | 0.979   | 0.944   | 0.990         |
| turn_at_n N=20 turns     | 1.009   | 0.938   | 1.000         |
| turn_at_n N=200 turns    | 0.983   | 0.980   | 1.000         |
| turn_at_n N=2000 turns   | 0.945   | 1.031   | 0.752         |

p50 ms: B/A min 0.771 max 1.077 over 14 tables

p95 ms: B/A min 0.815 max 1.148 over 14 tables
