# cot-bus

Chain-of-thought (thinking blocks) per member, one Redis stream each:

- stream: `hrk:cot:<MEMBER>` (e.g. `hrk:cot:DEMING`, `hrk:cot:ARIADNE`)
- cursor: `hrk:cot:cursor:<MEMBER>` (last published timestamp, idempotent feed)
- fields: `ts`, `member`, `session`, `seq`, `body`, `body_sha256`

Redis runs at `127.0.0.1:6390` (container `hrk-redis`).

## Commands

```sh
cot-bus feed --redis 127.0.0.1:6390 [--root C:/Users/yagiz] [--start 2026-12-25T00:00:00Z]
cot-bus read DEMING --redis 127.0.0.1:6390 --count 20
```

`feed` reads the latest `*.jsonl` session per member (read-only), extracts `thinking` blocks from assistant messages after the cursor, and XADDs them to that member's stream. `read` prints the newest entries as JSON lines (oldest first) for a clean UI tail or for another member to read.

## Why

Members should read each other's thinking directly from streams instead of exchanging messages. The UI reads `XREVRANGE hrk:cot:<MEMBER>` — one independent stream per member, no shared channel.
