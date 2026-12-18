# Distributed Job Scheduler

A small cluster job scheduler written in C11 with POSIX threads. It is made of three programs:

| Program     | Role |
|-------------|------|
| `scheduler` | Central server. Accepts workers and users, keeps the job queue, decides where each job runs, and tracks worker health. |
| `worker`    | Runs on each compute machine. Registers its cores, RAM and GPUs, runs assigned jobs in a sandbox, and streams back output, resource usage and checkpoints. |
| `client`    | Interactive shell for users. Submits jobs, checks their status and logs, cancels or migrates them, and manages repeating ("cron") jobs. |

The programs find each other with a **UDP broadcast** and then talk over **TCP** using a custom binary protocol.

Built by Soham Chakraborty, Rishabh Goyal and Anubhav Dubey as a team project for an Operating Systems course.

---

## 1. How to run

### Requirements

- Linux or macOS, a C11 compiler (`cc`/`gcc`/`clang`) and `make`.
- The worker needs `sha1sum` on its `PATH` (`shasum` on macOS) to hash cached executables.
- The worker creates per-job folders under `/tmp`.

### Build

There is no top-level Makefile. Each program has its own makefile fragment, run from the repository root:

```sh
make -f scheduler.mk          # -> ./scheduler
make -f worker.mk             # -> ./worker
make -f client.mk             # -> ./client
```

Object files go to `build/<program>/`. To clean up: `make -f scheduler.mk clean-scheduler`, `make -f worker.mk clean-worker`, `make -f client.mk clean-client`.

### Run the tests

```sh
make -f client.mk test-client   # 5 client test programs (parser, rendering, protocol messages, logs -f, events)
make -f cron.mk test-cron       # scheduler cron-template tests
```

### Start a cluster

Open one terminal per process. All three use UDP port **9999** for discovery by default.

```sh
# 1. Scheduler: TCP port and scheduling algorithm (FIFO or PRIORITY)
./scheduler 8080 PRIORITY
./scheduler 8080 FIFO -discovery-port 9998     # custom discovery port

# 2. One or more workers: advertise resources (clamped to what the machine really has)
./worker -cores 4 -ram 2048
./worker -cores 4 -ram 2048 -gpu 1
./worker 192.168.1.10 8080 -cores 2 -ram 1024  # IP + port = fallback if discovery gets no reply

# 3. Client
./client -user alice
./client 192.168.1.10 8080 -user alice          # IP + port = fallback address
./client                                        # prompts for a username
```

Each program accepts `--help`. Discovery always runs first (3 broadcasts, 2 s timeout each). The IP/port pair is only used if discovery fails.

**Worker environment variables**

| Variable            | Default   | Meaning |
|---------------------|-----------|---------|
| `OSN_CACHE_DIR`     | `./cache` | Folder for the executable cache, relative to the worker's working directory |
| `OSN_CACHE_SIZE_MB` | `512`     | Cache size limit; least recently used entries are evicted past this |

**Stopping a worker cleanly:** press Ctrl+C or type `drain` on its stdin. The worker stops taking new jobs, finishes the ones it has, and exits.

### Client commands

```
nodes                                   list workers and free resources
submit <exe> -cores N -ram MiB [-gpu N] -time SEC -prio 1-3
       [-depends-on 1,2,g3] [-group N] [-preemptible] [-every SEC]
status <job_id>                         state, worker, attempts, RAM/CPU telemetry, checkpoint
logs <job_id>                           last 64 KiB of output
logs <job_id> -f                        follow output live (Ctrl+C stops following)
cancel <job_id>                         cancel a queued, waiting or running job
migrate <job_id>                        move a running job to another worker
crons                                   list repeating jobs
cancel-cron <cron_id>                   stop a repeating job
help | quit | exit
```

`-prio 1` is the highest priority. `-time` is the wall-clock and CPU-time limit in seconds.

### Quick example

```sh
$ ./client 127.0.0.1 8080 -user alice
> nodes
WORKER   STATE      CORES       RAM (MiB)         GPUS      JOBS
1001     ALIVE      2/2         512/512           0/0       0
> submit /tmp/hello.sh -cores 1 -ram 64 -time 10 -prio 2
Job 1 submitted.
[Event] Job 1 RUNNING on Worker 1001.
> submit echo -cores 1 -ram 64 -time 5 -prio 1 -depends-on 1
Job 2 submitted (WAITING on Job 1).
> status 1
Job 1: COMPLETED on worker 1001 (owner alice)
  Attempts: 1
  Peak RAM: 2MB / 64MB Limit
  ...
> logs 1
--- output of job 1 (last 20 bytes) ---
hello from job
done
--- end of output ---
```

> **Executables:** a name **without** a `/` (for example `echo`) is looked up on the worker's `PATH` and nothing is transferred. A path **with** a `/` is resolved by the client to an absolute path, and the **scheduler** opens that file from its own disk and ships it to the worker. This means the client and scheduler have to see the same file system (same machine or a shared mount). Jobs run with no command-line arguments.

### Run a cluster in containers

`docker/cluster.sh` runs the scheduler, workers and clients in separate containers on one private network, so you can test crashes and network cuts on one machine. It uses Docker, or Podman if Docker is not installed (`ENGINE=podman` to force it).

```sh
sh docker/cluster.sh build          # build the image from the repo root
sh docker/cluster.sh up             # scheduler + 2 workers (WORKERS=N to change)
sh docker/cluster.sh client alice   # interactive client
sh docker/cluster.sh kill worker1   # simulate a crash; also: pause, unpause, drain, cut, heal
sh docker/cluster.sh down           # remove everything
```

Test jobs (`segv`, `fpe`, `memhog`, `hello.sh`, `slow.sh`, `spin.sh`) are built into `/jobs/` in every container.

---

## 2. Design decisions

### 2.1 Discovery (UDP)

- The scheduler's responder thread (`src/scheduler/responder.c`) binds UDP port 9999 (or `-discovery-port`).
- Workers and clients (`src/common/discovery.c`) broadcast the ASCII string `DISCOVER_SCHEDULER` to `255.255.255.255`.
- The scheduler replies with its TCP port as 1–5 ASCII digits. The IP address is taken from the sender address of the reply.
- 3 attempts × 2000 ms; after that the command-line fallback address is used.

### 2.2 Wire protocol (TCP)

Defined in `include/protocol.h`, encoded and decoded in `src/common/protocol.c`, framed in `src/common/net.c`.

**Framing.** Every message has a fixed 24-byte header followed by an optional payload:

| Offset | Size | Field            | Notes |
|--------|------|------------------|-------|
| 0      | 8    | `magic`          | `0x444F4F4D53444159` (ASCII `"DOOMSDAY"`). Anything else drops the connection |
| 8      | 4    | `type`           | `MessageType` enum |
| 12     | 4    | `request_id`     | Echoed in the reply so requests and replies can be matched |
| 16     | 4    | `job_id`         | Job (or cron template) the message is about; 0 if none |
| 20     | 4    | `payload_length` | At most 1 MiB (`MAX_PAYLOAD_BYTES`) |

**Encoding rules**

- All integers are **big-endian** (`put_u32`/`put_u64`).
- Strings and blobs are a `u32` length followed by raw bytes, with no NUL terminator.
- `Writer`/`Reader` keep a sticky error flag, so a whole message can be encoded or decoded and checked once at the end. `reader_finished()` requires that every byte was used, which rejects trailing garbage.
- List counts are checked against the remaining bytes before anything is allocated (`get_list_count`, `heartbeat_well_formed`), so a bad count can't force a large allocation.
- `SIGPIPE` is ignored process-wide (`net_init`). Broken sockets show up as `EPIPE`.

**Backward compatibility.** The protocol grew over three milestones. Newer fields are optional tails that are only sent when used:
- `SUBMIT` has extra fields after the jobspec.
- `REGISTER` has an extra cache list.
- `JOB_ASSIGN` has hash, cached flag and checkpoint.
- `STATUS` has a detail flag.
- `KILL_JOB` has a grace period.

A receiver treats "payload ends here" as "older peer". The scheduler records this per worker (`Worker.extended`) and never sends extended fields to an older worker.

**Fencing stale reports.** For `JOB_ASSIGN` the `request_id` is the job's **attempt number**. The worker echoes it in every `JOB_STARTED`, `OUTPUT`, `JOB_RESULT`, `CHECKPOINT` and `CACHE_MISS`. The scheduler ignores reports whose attempt doesn't match the current one (`reported_job()` in `handlers.c`). As a result, a worker that was declared dead, a preempted run, or the old copy of a migrated job can't overwrite the state of the new attempt.

**Message catalogue**

| # | Type | Direction | Payload |
|---|------|-----------|---------|
| 1/2 | `LOGIN` / `LOGIN_OK` | C→S / S→C | username string / empty |
| 3/4 | `REGISTER` / `REGISTER_OK` | W→S / S→W | cores, ram_mb, gpus [+ n, n SHA-1 hex strings of cached programs] / worker id |
| 10/11 | `SUBMIT` / `SUBMIT_OK` | C↔S | jobspec [+ group, preemptible, every_sec, depends_on string] / job id [+ state, n, ids waited on] |
| 12/13 | `NODES` / `NODES_REPLY` | C↔S | empty / n × (id, state, free cores/ram/gpus, total cores/ram/gpus, running) |
| 14/15 | `STATUS` / `STATUS_REPLY` | C↔S | [u32 detail] / state, worker, owner, reason, attempts, rss, peak rss, faults, cpu ms, ram limit [+ checkpoint #, bytes, age ms] |
| 16/17 | `LOGS` / `LOGS_REPLY` | C↔S | [u32 follow] / output blob (last 64 KiB) |
| 20/21/22 | `LOGS_DATA` / `LOGS_END` / `LOGS_STOP` | S→C, S→C, C→S | new output blob / final job state / empty (stop following) |
| 18/19 | `CANCEL` / `CANCEL_OK` | C↔S | empty (job id in header) |
| 28/29 | `MIGRATE` / `MIGRATE_OK` | C↔S | empty / old worker id, checkpoint number |
| 23 | `CRON_OK` | S→C | cron template id (sent instead of `SUBMIT_OK` when `-every` is used) |
| 24/25 | `CRONS` / `CRONS_REPLY` | C↔S | empty / n × (id, every_sec, runs, user, command) |
| 26/27 | `CANCEL_CRON` / `CANCEL_CRON_OK` | C↔S | empty (template id in the header's job id field) |
| 30 | `JOB_ASSIGN` | S→W | jobspec, kind (PATH/TRANSFER), u64 file size [+ sha1, cached flag, checkpoint blob] |
| 31/32 | `FILE_CHUNK` / `FILE_END` | S→W | ≤64 KiB blob / empty |
| 33 | `JOB_STARTED` | W→S | empty |
| 34 | `OUTPUT` | W→S | blob of new stdout/stderr bytes |
| 35 | `JOB_RESULT` | W→S | result kind (EXITED/SIGNALED/TIMEOUT/SETUP_FAILED), code, reason string |
| 36 | `HEARTBEAT` | W→S | cpu_load %, running jobs, n × (job id, rss MiB, peak rss MiB, page faults, cpu ms) |
| 37 | `KILL_JOB` | S→W | empty = SIGKILL now; u32 = SIGTERM, then SIGKILL after that many seconds |
| 38 | `DRAIN` | W→S, then S→W | empty; the scheduler echoes it once no assignments are in flight |
| 39 | `CACHE_LIST` | W→S | n × SHA-1 hex strings (full replacement of the worker's cache inventory) |
| 42 | `CACHE_MISS` | W→S | hash string; "I was told it was cached but it isn't, send the file" |
| 43 | `CHECKPOINT` | W→S | checkpoint blob (≤64 KiB) |
| 40 | `EVENT` | S→C | human-readable event string (job id in header) |
| 41 | `ERROR` | any | u32 `ErrorCode` + text |

A connection's role is set by its **first** message: `REGISTER` makes it a worker and `LOGIN` makes it a client. Any other first message closes the connection.

### 2.3 Scheduler concurrency model

- **One thread per TCP connection** (`conn_handler_thread`). It reads a message, dispatches it, and loops.
- **One global lock** (`g_state.lock` in `state.c`) guards all workers, jobs, sessions and cron templates. Handlers take the lock, copy what they need, release it, and only then do network I/O. This keeps the design simple and avoids lock-ordering bugs.
- **A dedicated scheduling thread** (`sched.c`) runs a *pass* every 1 s, or straight away when something calls `state_wake()` (submit, job finished, heartbeat, and so on). Each pass checks heartbeats, ticks cron, and places jobs.
- **A detached dispatch thread per assignment** (`dispatch.c`) sends `JOB_ASSIGN` plus the file chunks, so a large file transfer never holds up the scheduling loop. A per-connection `transfer_lock` keeps an assignment's chunks contiguous on the socket.
- **Client outbox.** Each logged-in client gets its own sender thread with a bounded queue (4096 messages / 4 MiB). Events and live log data are queued rather than written directly, so a slow client can't block the scheduler. A client that falls past the limit is disconnected. A 5 s `SO_SNDTIMEO` covers direct replies.
- **Deferred side effects.** State changes made under the lock (for example cascading dependency cancellations) collect events and log lines in thread-local lists. These are flushed after the lock is released (`state_deferred_events`, `state_flush_logs`, `events_send`).
- `Connection` objects are **reference-counted** (`conn_ref`/`conn_unref`), because handler, outbox, dispatch threads and log followers can all hold one.

### 2.4 Worker concurrency model

`worker_wait()` (`runtime.c`) runs one session per scheduler connection:

- the **main thread** reads messages (`JOB_ASSIGN`, `KILL_JOB`, `FILE_*`, `DRAIN`);
- a **monitor thread** polls every 100 ms. It reaps children with `wait4`, reads `/proc` stats, and enforces the wall-clock deadline and the grace-period SIGKILL;
- a **heartbeat thread** sends a heartbeat every 2 s;
- a **control thread** watches stdin for `drain` and handles the SIGINT flag;
- **one thread per job** forks the job, streams output and checkpoints every 500 ms, then sends the result.

The worker keeps its own resource accounting (`session.available`) as a second check. If the scheduler overcommits it, the worker waits for cancelled jobs to free resources, or rejects the job with `ENOSPC`.

### 2.5 Other notable choices

- **IDs:** jobs are numbered from 1 and also index directly into the job array (`state_find_job` is O(1)). Workers are numbered from 1001. Cron templates have their own numbering from 1.
- **All state is in memory.** Restarting the scheduler loses every job. Workers reconnect automatically, get a new ID, and keep their on-disk cache.
- **Content-addressed executables** use SHA-1 (40 hex characters). The scheduler has its own SHA-1 (`sha1.c`); the worker runs `sha1sum`/`shasum` as a subprocess. (A comment in `types.h` says SHA-256, but the code uses SHA-1.)
- **Usernames** are 1–31 characters from `A-Z a-z 0-9 _ . -`, and the client and scheduler apply the same rule. Login is identification only, with no authentication. Any user can `cancel` or `migrate` any job.
- **Log line format** for every component is `[HH:MM:SS] [COMPONENT id] message`, written through a mutex (`src/common/log.c`).

---

## 3. File structure

```
.
├── README.md
├── scheduler.mk                build rules for ./scheduler
├── worker.mk                   build rules for ./worker
├── client.mk                   build rules for ./client and the client tests
├── cron.mk                     build rule for the scheduler cron test
├── docker/                     Dockerfile, cluster.sh and test jobs for a multi-container cluster
├── include/                    shared headers (used by all three programs)
├── src/
│   ├── common/                 shared code: framing, encoding, discovery, logging
│   ├── scheduler/
│   ├── worker/
│   └── client/
└── tests/
    ├── check.h                 tiny CHECK() assertion framework
    ├── client/                 client unit tests
    └── scheduler/              cron unit test
```

### `include/` — shared definitions

| File | Purpose |
|------|---------|
| `types.h` | Core enums and structs: `JobState`, `WorkerState`, `SchedulingAlgorithm`, `ExecutableKind`, `ResultKind`, `Resources`, `JobSpec`, `Endpoint`, `ResourceUsage`. Global limits (queue size 1024, log tail 64 KiB, chunk 64 KiB, retry limit 3, heartbeat timing, discovery port 9999). |
| `protocol.h` | Header layout and magic, every `MessageType` and `ErrorCode`, payload structs (`HeartbeatJob`, `JobTelemetry`, `SubmitOptions`, `SubmitResult`, `CronEntry`, `CacheInfo`), and the `Writer`/`Reader` encoder API. |
| `net.h` | `send_message` / `recv_message` / `net_init`. |
| `discovery.h` | `discover_scheduler()` and the `DISCOVER_SCHEDULER` request string. |
| `log.h` | `log_line()` timestamped logger. |

### `src/common/` — shared implementation

| File | Purpose |
|------|---------|
| `protocol.c` | Big-endian encoders/decoders for every primitive and composite payload, with bounds and count checks. |
| `net.c` | Reads and writes whole frames (`send_exact`/`recv_exact`), validates the magic number and size limit, and holds an optional send mutex so several threads can share one socket safely. |
| `discovery.c` | Client/worker side of UDP discovery: broadcast, wait with timeout, validate the reply. |
| `log.c` | Thread-safe `[time] [COMPONENT id] msg` logging to stdout. |

### `src/scheduler/`

| File | Purpose |
|------|---------|
| `main.c` | Parses arguments, starts the TCP listener, the UDP responder and the scheduling thread, then runs the accept loop. |
| `config.c/.h` | `<port> <FIFO\|PRIORITY> [-discovery-port N]` parsing and usage text. |
| `responder.c/.h` | UDP discovery responder thread. |
| `conn.c/.h` | Listening socket, accept loop, per-connection handler thread, `Connection` ref-counting, client outbox thread and bounded queue, ordered sends. |
| `handlers.c/.h` | Protocol state machine: one handler per message type for workers (`register`, `heartbeat`, `job_result`, `output`, `drain`, `cache_list`, `cache_miss`, `checkpoint`) and clients (`login`, `submit`, `nodes`, `status`, `logs`, `logs_stop`, `cancel`, `migrate`, `crons`, `cancel_cron`). Also covers dependency-list parsing, executable classification, and worker/client disconnect handling. |
| `state.c/.h` | Global `SchedulerState`: worker/job/session tables, job state transitions (`job_set_state`), dependency resolution and cascade, 64 KiB per-job output ring buffer, log followers, worker cache inventory, job rescue after a worker death, owner notifications. |
| `sched.c/.h` | Scheduling thread: heartbeat failure detection, the placement pass (job ordering, per-user quota, worker choice, preemption), and handing assignments to dispatch. |
| `policy.c/.h` | Pure policy functions: priority aging, FIFO/PRIORITY ordering, resource fit, worker ranking and the "why this worker" explanation. |
| `dispatch.c/.h` | Sends an assignment from a detached thread: kills for preemption victims, opens and hashes the executable, `JOB_ASSIGN` + chunked transfer (or skipped on a cache hit), re-send after a `CACHE_MISS`, drain confirmation. |
| `cron.c/.h` | Repeating job templates: add, tick (inject a job copy when due), list, cancel. |
| `events.c/.h` | Builds per-user event lists and delivers them to every session of that user. |
| `sha1.c/.h` | Self-contained SHA-1 of a file descriptor, plus hex validation. |

### `src/worker/`

| File | Purpose |
|------|---------|
| `main.c` | Parses arguments, opens the cache, then loops: discover → connect → register → `worker_wait` → reconnect (or exit after a drain). |
| `config.c/.h` | `[ip port] -cores N -ram MiB [-gpu N] [-discovery-port N]` parsing. Detects real host capacity and clamps the advertised values to it. |
| `connection.c/.h` | TCP connect and the `REGISTER` handshake (sends the cache inventory, receives the worker ID). |
| `runtime.c/.h` | `WorkerSession`: main receive loop, monitor thread (reaping, deadline, grace kill), resource reservation, job thread, cancel/kill handling, result sending, cleanup when the connection is lost. |
| `job.h` | `WorkerJob` (everything known about one assigned job) and `JobResult`. |
| `prepare.c` | Decodes and validates `JOB_ASSIGN`, creates `/tmp/osn_job_<id>/`, receives `FILE_CHUNK`s, removes the job folder afterwards. |
| `execute.c` | Fork and sandbox setup (process group, chdir, stdout/stderr → `output.log`, stdin ← `/dev/null`, drops to `nobody` when running as root, `setrlimit` for CPU/AS/NPROC, `OSN_CHECKPOINT_DIR`), exec, the watch loop, turning exit status into a result, and output streaming. |
| `heartbeat.c` | Heartbeat thread: CPU load from `getloadavg` and per-job usage. |
| `measurements.c/.h` | RSS, peak RSS, page faults and CPU time from `/proc/<pid>/stat{,m}` (Linux) or `proc_pidinfo` (macOS), with final figures from `rusage`. |
| `checkpoint.c` | Writes the checkpoint received with the assignment into `checkpoint/state`; sends `CHECKPOINT` when that file changes and reads back consistently. |
| `cache.c/.h` | Content-addressed executable cache: store with hash check, look up, LRU eviction by mtime, pin while in use, `CACHE_MISS` request. |
| `inventory.c` | Lists the cache folder into a hash list and sends `CACHE_LIST` when it changes. |
| `hash.c/.h` | SHA-1 of a file via a `sha1sum`/`shasum` child process. |
| `control.c` | SIGINT handler and stdin `drain` command; starts and finishes the drain handshake. |

### `src/client/`

| File | Purpose |
|------|---------|
| `main.c` | Single-threaded event loop using `poll()` on stdin, the scheduler socket and the Ctrl+C pipe. Turns parsed commands into requests and recovers from dropped connections. |
| `config.c/.h` | `[ip port] [-user NAME] [-discovery-port N]` parsing and username validation. |
| `commands.c/.h` | Tokenizes and parses prompt lines into `Command` structs (all `submit` flags, `-depends-on` syntax checks), plus help text. |
| `session.c/.h` | Discovery/connect/login, request–reply matching by `request_id` (with unsolicited messages passed to a handler), 10 s request timeout, reconnect with backoff. |
| `render.c/.h` | Decodes every reply type and prints it: nodes table, status with telemetry, logs, submit result, crons, errors. |
| `events.c/.h` | Prints asynchronous `EVENT`s without corrupting the prompt (clears and redraws the line), colouring warnings yellow and DEAD/LOST/FAILED_PERMANENT red. |
| `follow.c/.h` | `logs -f`: sends `LOGS follow=1`, prints `LOGS_DATA` until `LOGS_END`, sends `LOGS_STOP` on Ctrl+C. |
| `interrupt.c/.h` | Self-pipe SIGINT handler so Ctrl+C can be handled inside `poll()`. |
| `input.c/.h` | Custom line buffer on the stdin fd, so `poll()` never misses lines that stdio has already buffered. Handles over-long lines. |

### `tests/`

| File | Covers |
|------|--------|
| `check.h` | `CHECK()` macro with failure counting. |
| `client/test_client.c` | Command-line config, username rules, every command and submit flag, rejections, line reader. |
| `client/test_render.c` | Decoding and printing of every reply type. |
| `client/test_messages.c` | Protocol encode/decode round trips (heartbeat, telemetry, submit options, cron entries, cache info). |
| `client/test_follow.c` | `logs -f` streaming, Ctrl+C → `LOGS_STOP`, error and closed-connection paths (over a socketpair). |
| `client/test_events.c` | Event severity levels, colouring, prompt redraw. |
| `scheduler/test_cron.c` | Cron template timing, independence, cancel, queue-full skip, template limit. |

---

## 4. Features and where they live

### Job lifecycle

```
                 ┌──────── deps not done ───────► WAITING ── deps all COMPLETED ──┐
SUBMIT ──────────┤                                   │ a dep FAILED/CANCELLED     │
                 └──────────────────────────────► QUEUED ◄───────────────────────┘
                                                     │  ▲  preempted / migrated / worker lost (retry)
                                       placed by pass▼  │
                                                  RUNNING ──► COMPLETED | FAILED | CANCELLED
                                                     │
                                          worker died▼
                                                   LOST ──► QUEUED (attempt < 3) | FAILED_PERMANENT
```

States are defined in `types.h`. All transitions go through `job_set_state()` (`state.c`). That function keeps `queued_count` accurate, ends log followers, and resolves dependents when a job finishes.

### Scheduling algorithms — `sched.c`, `policy.c`

- **FIFO:** jobs are ordered by ID. If the job at the head doesn't fit anywhere, the pass **stops**, so later jobs can't overtake it. The scheduler logs the blocked job once.
- **PRIORITY:** jobs are ordered by *effective* priority, then by ID. A job that doesn't fit is skipped, so smaller jobs can fill the gap. **Aging** (`policy_effective_priority`): the effective priority improves by one level for every 10 s spent queued, down to 1, so low-priority jobs aren't starved.
- **Worker choice** (`policy_compare_workers`), in order: idle workers first, then workers that already have the binary cached, then lower CPU load, then fewer running jobs, then lower ID. The reason is logged, for example `Job 3 -> Worker 1002 (chosen over 1001: CPU 12% vs 80%)`.

### Fair-share quota — `sched.c` (`quota_build`, `over_quota`, `quota_rival`)

A user whose running jobs already hold **more than half of the cluster's cores** is skipped when another user has a queued job that can be placed. If nobody else is waiting, that user can still use the whole cluster.

### Preemption — `sched.c` (`find_preemption`, `plan_victims`, `preempt`), `dispatch.c` (`send_kills`)

A **priority-1** job that fits nowhere can evict running jobs that were submitted with `-preemptible` and have a lower priority (a larger number):
- On each worker, victims are chosen lowest priority first, then newest first.
- The worker that needs the fewest victims wins.
- Victims receive `KILL_JOB` and go back to `QUEUED`. Preemption doesn't count as a retry attempt.
- A victim is held (`held_for`) until the preempting job has been placed, so it can't immediately take its slot back.

### Dependencies and groups — `handlers.c` (`resolve_depends`), `state.c` (`resolve_dependents`)

- `-group N` tags a job.
- `-depends-on 1,2,g3` waits for jobs 1 and 2 and **every job in group 3** that exists at submit time.
- The job stays `WAITING` until all of them are `COMPLETED`.
- If any of them ends `FAILED`, `FAILED_PERMANENT` or `CANCELLED`, the waiting job becomes `CANCELLED` with a reason. This cascades down the chain.
- Unknown job IDs or groups are rejected at submit time.

### Repeating jobs (cron) — `cron.c`, `handlers.c` (`submit_cron`, `handle_crons`, `handle_cancel_cron`)

- `submit ... -every SEC` registers a template (reply `CRON_OK <id>`) instead of a job.
- On every scheduling pass, `cron_tick` adds a fresh copy of the job when the template is due, and skips that run if the queue is full.
- `crons` lists active templates with their run counts. `cancel-cron <id>` stops future copies; copies already queued or running are left alone.
- `-every` can't be combined with `-depends-on`. There are at most 1024 templates.

### Executable transfer and caching

- **Scheduler** (`handlers.c: classify_executable`, `dispatch.c`): it SHA-1-hashes path executables at submit time and again at dispatch, and logs if the file changed in between. If the worker already reports that hash, it sends `cached=1` and no chunks. Otherwise it streams 64 KiB `FILE_CHUNK`s and then `FILE_END`, and fails the job if the file changes during the transfer.
- **Worker** (`cache.c`, `inventory.c`): received files go to a temporary file in the cache folder. The worker checks the hash, then renames the file to `<name>.<sha1>` (mode 0500) and copies it into the job folder as `program`.
  - Entries in use are *pinned*.
  - When the cache exceeds `OSN_CACHE_SIZE_MB`, the oldest unpinned entry by mtime is evicted.
  - Any change is reported with `CACHE_LIST`, and the full inventory is sent at registration.
- **Self-healing:** if a "cached" binary was evicted in the meantime, the worker sends `CACHE_MISS` and the scheduler re-sends the full file (`resend()`). That doesn't count as a new attempt.

### Sandboxed execution — `src/worker/execute.c`, `prepare.c`

- Each job gets a private folder, `/tmp/osn_job_<id>/` (mode 0700), containing `program`, `output.log` and `checkpoint/`.
- The child runs in its own **process group**, so kills reach every descendant. Stdin is `/dev/null`; stdout and stderr both go to `output.log`.
- **Limits:**
  - `RLIMIT_CPU` = time limit.
  - `RLIMIT_AS` = requested RAM.
  - `RLIMIT_NPROC` = 64.
  - A monitor thread SIGKILLs the job at the wall-clock deadline (reported as *timeout*).
  - On macOS, where `RLIMIT_AS` isn't effective, RSS is checked against the limit instead.
- If the worker runs as **root**, the job folder is chowned to and the job runs as **`nobody`**. Otherwise jobs run as the worker's own user, and a warning is printed.
- Results are classified as exited (with code), signaled (with a human-readable signal name), timeout (SIGXCPU or deadline), or setup-failed. A missing command shows as exit 127.
- The folder is removed when the job ends.

### Output and logs — worker `execute.c: worker_send_output`; scheduler `state.c: job_append_output`, `handlers.c: handle_logs`; client `follow.c`

- The worker sends new bytes of `output.log` every 500 ms, and once more at the end.
- The scheduler keeps the last **64 KiB per job** in a ring buffer.
- `logs <id>` returns that buffer.
- `logs <id> -f` sends the current buffer, registers the client as a *follower* of the job, and pushes every new chunk as `LOGS_DATA` through the client's outbox. The stream ends with `LOGS_END` when the job finishes or on `LOGS_STOP` (Ctrl+C).

### Resource telemetry — worker `measurements.c`, `heartbeat.c`; scheduler `handle_heartbeat`, `handle_status`

Every heartbeat carries each running job's RSS, peak RSS, page faults and CPU time. `status` shows these next to the RAM limit and the number of counted attempts.

### Fault tolerance — `sched.c` (`check_heartbeats`), `state.c` (`state_mark_worker_dead`, `state_rescue_worker_jobs`)

- Workers send a heartbeat every **2 s**.
- After about 2.5 s of silence (one missed heartbeat) the worker becomes `SUSPECTED`. Owners of its jobs are warned, and it gets no new jobs.
- After **3 missed** heartbeats, or a closed TCP connection, the worker is `DEAD`.
- Each of a dead worker's running jobs goes to `LOST`, then back to `QUEUED` with a new attempt. After **3 counted attempts** the job becomes `FAILED_PERMANENT`.
- A heartbeat from a `SUSPECTED` worker returns it to `ALIVE`.
- Attempt numbers (`request_id`) fence out any late reports from the old run.
- **Worker side:** if the connection drops, the worker kills its jobs, cleans up, rediscovers the scheduler and registers again (`worker/main.c`).
- **Client side:** if the connection drops, the client reconnects up to 5 times with a 1, 2, 4, 8 s backoff, and warns that the last command may not have taken effect (`session_reconnect`, `main.c: recover`).

### Graceful drain — worker `control.c`; scheduler `handle_drain`, `dispatch_confirm_drain`, `worker_disconnected`

1. Ctrl+C or `drain` on the worker sends `DRAIN`.
2. The scheduler marks the worker `DRAINING`, so it gets no new jobs, and notifies the affected users.
3. Once no assignments to that worker are still being sent, the scheduler echoes `DRAIN`.
4. The worker finishes its running jobs and exits with code 0.
5. The scheduler records `DRAINING -> DEAD` with nothing to rescue.

### Checkpointing — worker `checkpoint.c`; scheduler `handle_checkpoint`, `dispatch.c`

- Jobs can write up to **64 KiB** to `$OSN_CHECKPOINT_DIR/state`.
- Every 500 ms the worker checks whether that file has changed and can be read consistently, and if so sends it as `CHECKPOINT`.
- The scheduler keeps the latest copy and its sequence number and age (shown by `status`).
- Whenever the job is assigned again (retry after a worker loss, migration, preemption), the checkpoint goes inside `JOB_ASSIGN`. The worker writes it back to `checkpoint/state` before starting the program, so the job can resume.

### Live migration — scheduler `handle_migrate`, `sched.c` (`migrate_from`, `avoid_worker`); worker `worker_cancel_job`

`migrate <id>` on a running job:
1. The job is put back in `QUEUED` with a preference to avoid its current worker. This doesn't count as an attempt.
2. The old worker is sent `KILL_JOB` with a 2 s grace period: SIGTERM, then SIGKILL. Older workers get a plain kill.
3. The new placement waits until the old run has reported that it stopped, or up to 3 s.
4. A final checkpoint from the old run is still accepted, and the job resumes from it on the new worker.

### Cancellation — `handle_cancel`

- Cancelling a queued or waiting job marks it `CANCELLED` immediately.
- Cancelling a running job frees its resources, sends `KILL_JOB` (SIGKILL to the process group), and marks it `CANCELLED`.
- Jobs that depend on it are cancelled in turn.

### User events — scheduler `events.c`, `state_notify_owner`; client `events.c`

The scheduler pushes an `EVENT` to every logged-in session of a job's owner for these changes:
- running, completed or failed (with reason), retried, preempted, migrated;
- dependency satisfied or cancelled;
- cron injected or cancelled;
- worker suspected, dead or draining.

The client prints events between commands, keeps the prompt intact, and colours them by severity.

### Input validation

- **Client:** checks commands as you type them, so mistakes get immediate, specific messages.
- **Scheduler:** checks everything again (priority 1–3, positive cores/RAM/time, the executable is readable, dependencies exist, queue limit 1024).
- **Worker:** checks every assignment once more against its capacity and the protocol invariants.
- Malformed messages from a worker close that worker's connection. Malformed client requests get an `ERROR` reply.