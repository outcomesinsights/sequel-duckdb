# DuckDB 2.0.1 against 1.5.6 on titan, 2026-12-11

## Question

Ryan asked on 2026-12-11: build DuckDB 2.0.1 for titan, and find out whether the speed
regressions of 2.0.0 are still present. The 2.0.0 tests of 2026-10-22 found two regressions:

- t_shank's export was 15% slower. All of the loss was in small metadata statements
  (duckdb/duckdb#27574, #25301).
- hew's pdesaf_plus step was 65% slower. That test compared the official 1.5.5 binary with a
  local 2.0.0 build, so it could not tell whether 2.0 or the local build caused the loss.

This test adds a local 1.5.6 build with the same compiler and CPU flags as the 2.x builds.

## Result

- **The regressions are still present in 2.0.1.** Small statements cost 64% to 82% more than on
  1.5.6. hew's step takes 32% longer, uses 53% more CPU time, and uses 85% more peak memory.
- **2.0.1 is better than 2.0.0 on hew's step:** 129 s against 163 s. 1.5.6 takes 98 s.
- **2.0.1 is worse than 2.0.0 on `information_schema` queries:** 2,233 µs against 1,860 µs.
- **The local build does not cause the regressions.** The local 1.5.6 build is as fast as the
  official 1.5.6 binary on hew's step (98 s against 103 s), and 3% to 7% slower on small
  statements.
- **All outputs are identical.** Every hew run produced 244,075,503 rows and the same row-hash
  fingerprint as the 2026-10-22 runs (`583760777521393910`).
- **DuckDB 2.0.1 fixes the interval merge** (duckdb/duckdb#28308, backported as `63a0e529d83`).
  See bead sequel-duckdb-gua. This is a correctness fix, not a speed change.

## Builds

| Label | Version             | Source                                                     | Compiler and flags                                                                          |
| ----- | ------------------- | ---------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| s156  | v1.5.6 `069cc9f9b5` | official release CLI (hew's `vendor/duckdb/v1.5.6/duckdb`) | DuckDB's release build                                                                      |
| l156  | v1.5.6 `069cc9f9b5` | `~/.local/opt/duckdb/v1.5.6-x86-64-v2`, built 2026-12-11   | g++ 13.3.0, `-O3 -march=x86-64-v2 -mtune=generic`                                           |
| l200  | v2.0.0 `d54cbbe3df` | `~/.local/opt/duckdb/v2.0.0`, built 2026-10-22             | `make release DUCKDB_OPTIMIZATION_PROFILE=EXTENSION` (x86-64-v2)                            |
| l201  | v2.0.1 `8d78114e90` | `~/.local/opt/duckdb/v2.0.1`, built 2026-12-11             | g++ 13.3.0, `DUCKDB_OPTIMIZATION_PROFILE=EXTENSION` (`-O3 -march=x86-64-v2 -mtune=generic`) |

home-manager's `ops/duckdb-build.sh` built l200 and l201. DuckDB 1.5 has no
`DUCKDB_OPTIMIZATION_PROFILE` option, so l156 got the same flags through `CFLAGS` and
`CXXFLAGS`. A copy of the script installed l156 to its own directory, because
`~/.local/opt/duckdb/v1.5.6` holds the official 1.5.6 library that t_shank's perf docs use. The
script checked each build: x86-64-v2 flags in every compile command, no AVX (ymm) instructions,
and the expected version.

## Test 1: cost of one small statement

One CLI process runs 20,000 statements of one kind against a 1,000-row table. The time of a run
with only the setup statements is subtracted. Three repetitions, with the order of the builds
rotated in each. The numbers include the CLI's parsing of the input and printing of results, so
they are larger than the library's own cost. The comparison between builds is what matters.

Median µs per statement (3 runs each):

| Case                               |  s156 |  l156 |  l200 |  l201 | l201 / l156 |
| ---------------------------------- | ----: | ----: | ----: | ----: | ----------: |
| `SELECT 1`                         |   236 |   249 |   380 |   409 |        1.64 |
| `information_schema.tables` lookup | 1,194 | 1,227 | 1,860 | 2,233 |        1.82 |
| `SELECT * FROM t LIMIT 0`          |   261 |   279 |   485 |   469 |        1.68 |
| `INSERT INTO t VALUES (...)`       |   496 |   524 |   885 |   862 |        1.65 |

Runs of one build and case differ by less than 10%, except s156 `SELECT 1` (196 to 236 µs) and
l201 `INSERT` (774 to 896 µs).

The upstream state on 2026-12-11: #27574 (2x per-statement cost) is closed. #25301 (prepare is
3 to 6 times slower) and #27634 (planning `INSERT ... VALUES` is 3 times slower) are open.

## Test 2: hew's pdesaf_plus step

The method of hew's 2026-10-22 test (hew `docs/perf/duckdb20-2026-10-22.md`). One CLI process
runs hew's derived SQL `pdesaf_plus.sql` (sha256 prefix `9acc61d0ce7dde88`, dated 2026-10-25).
It reads 244,075,503 rows from 769 parquet files (9.5 GB). It uses regex functions and a
`row_number()` over all rows, and it writes 64 partitions with `COPY ... PARTITION_BY`. Settings:
`threads=32`, no `memory_limit`, `enable_external_file_cache=false`, `-init /dev/null`. Two
rounds, the second in reverse order. The output fingerprint (row count and `bit_xor(hash(row))`)
is always computed with s156.

| Build | Round 1 s | Round 2 s | Mean s | CPU s (mean) | Peak RSS GiB |
| ----- | --------: | --------: | -----: | -----------: | -----------: |
| s156  |     106.8 |      99.3 |  103.1 |        2,605 |    59.7-59.9 |
| l156  |      96.5 |      99.1 |   97.8 |        2,545 |    59.3-59.7 |
| l200  |     157.9 |     168.5 |  163.2 |        3,670 |  104.0-105.6 |
| l201  |     133.3 |     124.9 |  129.1 |        3,896 |  109.5-110.1 |

Against l156, l201 takes 32% longer, uses 53% more CPU time, and uses 85% more peak memory.

1.5 took about 150 s on 2026-10-22 and about 100 s here. The SQL file changed on 2026-10-25,
and the output fingerprint did not. This test does not explain the difference. It does not
affect the comparison, because all builds ran the same SQL in the same hour.

## Conditions

- **Host:** titan, 2 x Xeon E5-2690 v2 (Ivy Bridge, no AVX2), 40 hardware threads, 1.5 TB RAM.
- **Commit:** sequel-duckdb `ddd62dd` (no gem code ran; the tests use the DuckDB CLI only).
- **titan-lock:** each repetition of test 1 and each run of test 2 was one `titan-lock perf`
  iteration. All 12 were CLEAN.
- **Other load (below), 07:06 to 07:36:** the whole machine averaged 45% CPU (max 96%, which
  includes DuckDB). Outside DuckDB, the largest processes averaged under one core each
  (xcloud-agent 0.7, a Python `MainThread` 0.6, java 0.4).

## Decision

None yet. The fleet stays on library 1.5.x (ruled 2026-10-28 and 2026-11-05). Ryan re-evaluates
2.x in January 2027. home-manager bead hm-x7nf tracks the re-check.

## Sources

In `claude_stuff/duckdb201/` of the main checkout (not tracked):

- `stmt-bench.zsh` and `stmt-bench-20261211-070615.log` (test 1).
- `hew-ab.zsh`, `hew-ab-20261211-071821.log`, and `hew-ab-20261211-071821/` with the
  `/usr/bin/time -v` output of each run (test 2).
- `interval-probe-20261211-*.log` (the interval fix check).
- Build logs in home-manager `claude_stuff/`: `duckdb-build-v2.0.1-20261211-064913.log` and
  `duckdb-build-v1.5.6-20261211-070140.log`.
