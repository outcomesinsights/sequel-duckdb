---
id: sequel-duckdb-gz8
title: 'Khan review 2026-12-09: PR #54 blob literal: concerns not substantiated'
status: deferred
type: concern
created_at: 2026-12-09T18:20:10.007358+00:00
updated_at: 2026-12-09T18:20:10.540532+00:00
tags:
  - khan
---

Khan review of PR #54 (outside contribution from East Agile Tracker): `literal_blob` and `literal_blob_append` in `lib/sequel/adapters/shared/duckdb.rb` change from hex text (`'0001ff'`) to DuckDB's escaped blob literal (`'\x00\x01\xFF'::BLOB`). PR head 3b83aea on a9b7393.

The fix itself is correct: on main, DuckDB 1.5.6 stores 3 bytes as 6 ASCII hex characters; on the PR the bytes round-trip. Full suite on the PR: 893 runs, 0 failures, 1 skip (also skipped on main), on DuckDB 1.5.6 and on the custom 2.0.0 build.

Every concern below was NOT SUBSTANTIATED: the mechanism reproduces, but no real caller or data triggers it. C1 to C5 share one root: the literal dispatcher sends EVERY ASCII-8BIT String (not only `Sequel::SQL::Blob`) to `literal_blob_append`, so such a string is now typed BLOB instead of VARCHAR.

## Shared premise evidence

- A tracer prepended to `DatasetMethods#literal_append` logged ASCII-8BIT non-Blob strings during the full suites of roobetl (394 runs), sequelizer (260), summarb (169), and conceptql `test-duckdb` (1632). Binary hits: 0 of 2455 runs.
- A static trace of every binary source (`binread`, `.b`, `URI.open`, `recognize_path`) in the 7 consumers (conceptql, sequelizer, t_shank, jigsaw-diagram-editor, summarb, hew, roobetl) found each one converted with `force_encoding(UTF_8)`, parsed, or not sent to Sequel.
- Of 10 DuckDB types checked, only BLOB and BIT come back from the duckdb gem as ASCII-8BIT.
- Real data: 0 BLOB or BIT columns in 107 readable `*.duckdb` files under ~/projects (plus 5 on Dropbox, samba, and ~/tmp), and 0 in 3082 parquet files from our data.
- A past trigger existed: bead jigsaw-diagram-editor-qlab.2 found that `recognize_path` returned ASCII-8BIT path parameters that reached `where` on DuckDB. Commit 9f45a8a8d in jigsaw-diagram-editor fixed it with `force_encoding`. On the PR, such a value would have matched correctly.

## C1: ASCII-8BIT search value against a VARCHAR column matches wrong rows

Verdict: NOT SUBSTANTIATED. DuckDB casts the VARCHAR column to BLOB and decodes `\xHH` text in stored values.

```
pr-54: where(s: "aA".b)      => ["a\\x41", "aA"]
pr-54: where(s: 'a\x41'.b)   => []
main:  both                  => []
pr-54: any row with a backslash not followed by xHH => Conversion Error: Invalid hex escape code ... "C:\path"
```

Would change the verdict: a consumer that passes an ASCII-8BIT value to `where`/`exclude` against VARCHAR data containing backslashes.

## C2: ASCII-8BIT JSON text into a JSON column is stored as a JSON string scalar

Verdict: NOT SUBSTANTIATED. Main raised "Malformed JSON" (loud). The PR stores a string scalar silently.

```
pr-54: insert(v: '{"a":1}'.b) stores "{\x22a\x22:1}", json_extract(v,'$.a') => nil
```

Frequency: 0 of 9 real JSON columns (all roobetl, in 16 DuckDB files) receive binary input. roobetl builds JSON with `JSON.generate` or from CSV parsed after `force_encoding(UTF_8)`.

Would change the verdict: a writer that builds JSON from `File.binread`, `URI.open`, or `.b` without forcing UTF-8.

## C3: ASCII-8BIT text into a VARCHAR column is stored with \\xHH escapes

Verdict: NOT SUBSTANTIATED, and not a regression: main stored all of it as hex text.

```
pr-54: "it's".b => it\x27s     "café".b => caf\xC3\xA9
main:  "it's".b => 69742773    "café".b => 636166c3a9
```

Would change the verdict: the same trigger as C1, for insert or update.

## C4: a BIT value read back and written again is silently corrupted

Verdict: NOT SUBSTANTIATED. The gem returns BIT as ASCII-8BIT `"0101"`. The PR writes back 32 bits `00110000001100010011000000110001`. Main raised a Conversion Error.

Frequency: 0 BIT columns in 112 DuckDB files and 3082 parquet files. 0 BIT references in consumer code.

Would change the verdict: any BIT column in use.

## C5: Sequel.lit of a binary string becomes a BLOB value, not SQL

Verdict: NOT SUBSTANTIATED, and it predates the PR (main emitted hex text). The encoding check runs before the LiteralString case.

Frequency: 0 binary arguments among about 25 `Sequel.lit` sites in the consumers.

## C6: the PR's test edits weaken assertions

Verdict: NOT SUBSTANTIATED. With the lib reverted to a9b7393:

```
blob_test.rb:        11 runs, 11 assertions, 9 failures
type_test.rb:        34 runs, 228 assertions, 4 failures
end_to_end_test.rb:   7 runs, 394 assertions, 1 failures
```

The old literal expectations used `unpack1("H*")`, the same expression as the code, so they were tautological. The removed hex-decode blocks corrupted `("A" * 1000).b`, which is all hex digits. `test_empty_blob_round_trips` and `test_where_matches_a_stored_blob` pass on both versions, which is harmless.

## C7: large blobs use far more memory

Verdict: NOT SUBSTANTIATED. The mechanism is real: one `format` call per byte.

```
10 MB random blob literal, Ruby 4.0.10
main:  literal=20MB time=0.05s  peakRSS=64MB
pr54:  literal=40MB time=12.74s peakRSS=2024MB
```

Frequency: 0 BLOB columns in 107 DuckDB files. 0 `Sequel.blob` or `File` columns in the 7 consumers.

Would change the verdict: any consumer that stores BLOB data. The likely fix (not measured): build `unpack1("H*")` once and insert `\x` before each pair of digits.

## Not tested

- t_shank and jigsaw-diagram-editor suites (need docker and Postgres), and hew's suite. These three were traced statically only.
- 3 locked DuckDB files under roobetl/claude_stuff/iol-store-\*.
- CI on the PR (fork PR, CI did not run).

Logs (claude_stuff, sequel-duckdb): khan-brief-20261209-100146.md, khan-blob-hunter-\*.log, khan-verify-ascii8bit-20261209-101002.log, khan-verify-tests-20261209-101007.log, pr54-repro-20261209-095757.log, pr54-suite-20261209-095804.log.
