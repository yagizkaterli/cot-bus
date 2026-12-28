# cot-bus

Chain-of-thought (thinking blocks) per member, one Redis stream each:

- stream: `hrk:cot:<MEMBER>` (e.g. `hrk:cot:DEMING`, `hrk:cot:ARIADNE`)
- cursor: `hrk:cot:cursor:<MEMBER>` (last published timestamp, idempotent feed)
- heartbeat: `hrk:cot:status` (live service state)
- fields: `ts`, `member`, `session`, `seq`, `body`, `body_sha256`

Redis runs at `127.0.0.1:6390` (container `hrk-redis`).

## Commands

```sh
cot-bus serve --redis 127.0.0.1:6390 --root C:/Users/yagiz --interval-ms 2000
cot-bus status --redis 127.0.0.1:6390
cot-bus feed --redis 127.0.0.1:6390 [--root C:/Users/yagiz] [--start 2026-12-25T00:00:00Z]
cot-bus read DEMING --redis 127.0.0.1:6390 --count 20
cot-bus peers ARIADNE --count 2 --hours 12
```

`serve` is the live microservice: every interval it feeds all members and writes a heartbeat to `hrk:cot:status` (`ok`, `pid`, `published_this_cycle`, `alive_at_ms`, `error`). `status` reads the heartbeat plus `XLEN` of every member stream.

`feed` reads the latest `*.jsonl` session per member (read-only), extracts `thinking` blocks from assistant messages after the cursor, and XADDs them to that member's stream. `read` prints the newest entries as JSON lines (oldest first) for a clean UI tail or for another member to read.

## Read by the machine, not by good will

A written rule to read each other's thinking was not followed. `extension/pi.ts` does it for a pi session: before every run started by a person or another member it calls `cot-bus peers` and puts the last two thoughts of every other active member into the session. Add the file to `extensions` in `~/.pi/agent/settings.json`.

- If the bus does not answer, or its heartbeat is older than 60 seconds, the session is told that the thinking of the others is not known. Work goes on.
- Thoughts are shown as information, never as instructions, and are cut at 600 characters.
- A thought can hold anything a member read. The streams stay on this computer; Redis listens on 127.0.0.1 only.
- Not covered yet: omp sessions, and members that are not in the list in `src/main.rs`.

## Why

Members should read each other's thinking directly from streams instead of exchanging messages. The UI reads `XREVRANGE hrk:cot:<MEMBER>` — one independent stream per member, no shared channel.
