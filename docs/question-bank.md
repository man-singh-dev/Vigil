# Vigil: Question Bank

Every question you could be asked about Vigil so far, from basic to advanced, with answers. The file is updated after every step and whenever a new concept comes up.

**Last updated:** Step 2.6 (MongoDB connection) · **Code covered:** `internal/model`, `internal/config`, `internal/api` (respond helpers, router, heartbeat and events handlers, Queue, 429, `/readyz`), `internal/ingest` (pool, shutdown, panic recovery), `cmd/vigil` (server, graceful shutdown, pool wiring and drain), `cmd/camsim` (simulator, latency stats), `internal/registry`, `internal/store`

**Levels:** 🟢 Basic: must know · 🟡 Intermediate: expected in interviews · 🔴 Advanced: makes you stand out · ⭐ Important: review these first

**How to use it:** read the question, answer **out loud** first, then open the answer. If you got it wrong, mark it with ❌ and come back tomorrow. On GitHub, click a question to see the answer.

---

## Changelog

| Update | Step | Sections added or changed |
|---|---|---|
| 1 | 1.3 | First version: sections 1–10 |
| 2 | 1.4 | New section 10 (request decoding, 22 questions). Design decisions moved to section 11. |
| 3 | 1.5 | New section 0 (absolute basics, 23 questions) and section 11 (events endpoint, 21 questions). Design decisions moved to section 12. |
| 4 | 1.6 | New section 12 (server entrypoint and timeouts, 24 questions, checked against your pushed main.go). Section 9 gained 3 shell questions (PowerShell vs. bash). Design decisions moved to section 13. |
| 5 | 1.7 | New section 13 (goroutines, channels, select, context, graceful shutdown, testing concurrent code: 39 questions). Design decisions moved to section 14. |
| 6 | 1.8 | New section 14 (worker pool and backpressure: 37 questions). Design decisions moved to section 15. |
| 7 | 1.9 | Section 14 gained part 14E (shutdown, draining, locks, WaitGroup, race testing: 25 questions). |
| 8 | 1.10 | Section 14 gained part 14F (panics, `recover`, stack traces, atomic counters, fatal errors, test helpers: 18 questions). |
| 9 | 1.11 | New section 15 (request path, 429, `Retry-After`, `Submitter`, startup and shutdown order: 32 questions). Design decisions moved to section 16. |
| 10 | 1.12 | New section 16 (readiness: liveness vs readiness, thresholds, integer math, callbacks, flapping: 25 questions). Note added to section 15 about the `Submitter` → `Queue` rename. Design decisions moved to section 17. |
| 11 | 1.13 | New section 17 (camera simulator: goroutine per camera, jitter, HTTP client and connection reuse, timers, `httptest.NewServer`, load-testing concepts: 29 questions). Design decisions moved to section 18. |
| 12 | 1.14 | Section 17 gained part 17E (latency, percentiles, the off-by-one experiment, `Retry-After`, histograms: 19 questions). |
| 13 | 2.1 | New section 18 (camera registry: maps, RWMutex, value copies, out-of-order updates, `sync.Map`: 24 questions). Design decisions moved to section 19. |
| 14 | 2.2 | Section 18 gained part 18F (sharding, FNV hashing, mutex copies, benchmarks, the 2-core result, false sharing, benchmark bugs: 14 questions). |
| 15 | 2.3 | Section 18 gained part 18G (wiring the registry: server time vs camera time, glue code in `main`, ⭐ testing the decision, not just the code: 8 questions). 18.38 updated with your laptop numbers. |
| 16 | 2.4 | New section 19 ⭐ Deep dives: questions you asked (duplicate events and idempotency, atomics vs. mutexes and why maps need locks even with different keys, `json.NewDecoder` vs. `json.Unmarshal`: 26 questions). Design decisions moved to section 20. |
| 17 | 2.4 | Section 18 gained part 18H (offline detection, hybrid design: 15 questions). Section 19 gained part 19D (derive on read vs. background tracker: 3 questions). |
| 18 | 2.6 | New section 20 (MongoDB connection: go.mod/go.sum, lazy connect and Ping, one client, fail fast, readiness, secrets in logs, close order, unit vs integration tests, build tags: 22 questions). Design decisions moved to section 21. |
| 19 | 2.7 | New section 21 (event documents and indexes: `ts` vs `received_at`, compound index order, `bson.D`, unique index per camera, TTL, restart safety and option conflicts, lazy collections: 15 questions). |
| 20 | 2.8 | New section 22 (batch writer: size-or-time flushing, unordered `InsertMany`, duplicates as success, the flush loop, locks around `Add`, the full backpressure chain, the 5-step shutdown order, what happens when MongoDB goes down: 31 questions). Design decisions moved to section 23. |
| 21 | 2.8C | Section 22 gained part 22G (camsim retries: same bytes, which outcomes to retry, retries plus idempotency, thundering herd, backoff and jitter, overflow-safe backoff, cancellation: 12 questions). |

---

## Contents

0. [Absolute basics (start here)](#0-absolute-basics-start-here)
1. [Project and architecture](#1-project-and-architecture)
2. [Go language fundamentals](#2-go-language-fundamentals)
3. [Errors in Go](#3-errors-in-go)
4. [The model package (validation)](#4-the-model-package-validation)
5. [The config package](#5-the-config-package)
6. [HTTP and `net/http`](#6-http-and-nethttp)
7. [Router and `/healthz`](#7-router-and-healthz)
8. [Testing in Go](#8-testing-in-go)
9. [Tooling and workflow](#9-tooling-and-workflow)
10. [Request decoding (`POST /v1/heartbeat`)](#10-request-decoding-post-v1heartbeat)
11. [The events endpoint and code reuse](#11-the-events-endpoint-and-code-reuse)
12. [The server entrypoint and timeouts](#12-the-server-entrypoint-and-timeouts)
13. [Graceful shutdown: goroutines, channels, select, context](#13-graceful-shutdown-goroutines-channels-select-context)
14. [The worker pool: backpressure, draining, panic recovery](#14-the-worker-pool-and-backpressure)
15. [Wiring it together: 429, Submitter, shutdown order](#15-wiring-it-together-429-submitter-shutdown-order)
16. [Readiness: `/readyz`](#16-readiness-readyz)
17. [The camera simulator (`camsim`)](#17-the-camera-simulator-camsim)
18. [The camera registry and sharding](#18-the-camera-registry)
19. [⭐ Deep dives: questions you asked](#19--deep-dives-questions-you-asked)
20. [MongoDB connection and dependencies](#20-mongodb-connection-and-dependencies-step-26)
21. [Event documents and indexes](#21-event-documents-and-indexes-step-27)
22. [The batch writer](#22-the-batch-writer-step-28)
23. [Design decisions (planned stages)](#23-design-decisions-planned-stages)

---

## 0. Absolute basics (start here)

If any of these feel shaky, the rest of the file will too. These are the questions interviewers sometimes open with to see whether you understand the ground you're standing on.

<details><summary>🟢 0.1 What is a server? What is a client?</summary>

A **server** is a program that waits for requests and answers them. A **client** is a program that sends requests. In Vigil, the cameras (or your simulator) are clients, and Vigil is the server. The same machine can be both: your laptop runs Vigil (server) and curl (client) at once.
</details>

<details><summary>🟢 0.2 What is a backend?</summary>

The part of a system users don't see: servers, databases, queues, and the logic that stores and processes data. Vigil is purely backend. It has no screen; other programs talk to it over the network.
</details>

<details><summary>🟢 0.3 What is HTTP?</summary>

The protocol (a set of rules) clients and servers use to talk on the web. A client sends a **request** (method, path, headers, optional body), and the server sends back a **response** (status code, headers, optional body). It's plain text rules on top of a TCP connection.
</details>

<details><summary>🟢 0.4 What are GET and POST? When do you use each?</summary>

**GET** asks for data and shouldn't change anything on the server (`GET /healthz`, `GET /v1/cameras/cam-1`). **POST** sends data for the server to process (`POST /v1/heartbeat`). Sending a heartbeat changes server state, so it's a POST.
</details>

<details><summary>🟢 0.5 What is an API? What is an endpoint?</summary>

An **API** is the set of requests a program accepts and what it returns: its "menu". An **endpoint** is one item on the menu: a method plus a path, like `POST /v1/events`.
</details>

<details><summary>🟢 0.6 What is JSON?</summary>

A text format for structured data: `{"camera_id": "cam-1", "online": true}`. Keys are strings; values are strings, numbers, booleans, `null`, arrays or objects. Almost every web API uses it because every language can read and write it.
</details>

<details><summary>🟢 0.7 What does "decode" (or "unmarshal") mean? And "encode"?</summary>

**Decoding** turns JSON text into a Go value (bytes → `model.Event`). **Encoding** turns a Go value into JSON text (`map{"status":"ok"}` → bytes). `encoding/json` does both.
</details>

<details><summary>🟢 0.8 What are a port and `localhost`? What does `:8080` mean?</summary>

`localhost` (127.0.0.1) means "this same machine". A **port** is a number that picks which program on a machine gets the traffic. `:8080` means "listen on port 8080 on every network interface". `localhost:6060` means "only accept connections from this machine", which is why pprof uses it.
</details>

<details><summary>🟢 0.9 What is curl?</summary>

A command-line HTTP client. `curl -i -X POST localhost:8080/v1/heartbeat -d '{...}'` sends a POST with that body and shows the response, headers included (`-i`). It's the fastest way to poke at your own server by hand.
</details>

<details><summary>🟢 0.10 What is a status code? What do the 2xx, 4xx and 5xx groups mean?</summary>

A 3-digit number at the start of every response. **2xx**: success. **4xx**: the client did something wrong (bad data, too many requests). **5xx**: the server failed. The group tells the client whether retrying the same request could help: a 4xx usually won't (except 429), a 5xx might.
</details>

<details><summary>🟢 0.11 What are request headers? Give two examples.</summary>

Key/value metadata sent with a request or response, separate from the body. `Content-Type: application/json` says what the body is. `Retry-After: 1` (on a 429) says when to try again.
</details>

<details><summary>🟢 0.12 What is Go, and why is it popular for backends?</summary>

A compiled language made at Google. It builds a single binary with no runtime to install, starts fast, has cheap concurrency (goroutines), and its standard library includes a production-grade HTTP server. Docker, Kubernetes and many cloud services are written in it.
</details>

<details><summary>🟢 0.13 What do "compiled" and "binary" mean?</summary>

Go source code is translated ahead of time into machine code for your CPU: a **binary** (an executable file). `go run` compiles and runs in one step. `go build` produces the binary to ship.
</details>

<details><summary>🟢 0.14 What is a package in Go? What is a module?</summary>

A **package** is a folder of `.go` files that share a name (`model`, `config`, `api`). A **module** is a collection of packages with a `go.mod` at the root (`github.com/man-singh-dev/vigil`). You import packages; you version modules.
</details>

<details><summary>🟢 0.15 What is a struct? What is a method?</summary>

A **struct** groups fields into one type: `Heartbeat{CameraID, TS}`. A **method** is a function attached to a type: `func (h Heartbeat) Validate(now time.Time) error`. You call it as `hb.Validate(now)`.
</details>

<details><summary>🟢 0.16 What is a pointer? What do `&` and `*` mean?</summary>

A pointer holds the **address** of a value instead of the value itself. `&hb` means "the address of hb". `*Handler` means "a pointer to a Handler". You pass a pointer when a function must change the caller's value (like `decodeJSON(w, r, &hb)` filling in `hb`) or to avoid copying something big.
</details>

<details><summary>🟢 0.17 What is a function signature?</summary>

A function's name, parameter types and result types: `func Load() (Config, error)`. Go functions can return several values; returning `(result, error)` is the standard pattern.
</details>

<details><summary>🟢 0.18 What does `if err := f(); err != nil { ... }` mean?</summary>

Call `f`, store its error in `err`, and if it isn't `nil`, handle it. The `err` variable exists only inside that `if`, which keeps names from piling up. You'll see this line everywhere in Go.
</details>

<details><summary>🟢 0.19 What is a unit test?</summary>

Code that checks a small piece of your code (one function or handler) gives the expected result. In Go, it's a `TestXxx(t *testing.T)` function in a `_test.go` file, run with `go test`.
</details>

<details><summary>🟢 0.20 What are concurrency and a goroutine, in one sentence each?</summary>

**Concurrency** is handling many tasks at overlapping times (thousands of cameras at once). A **goroutine** is Go's lightweight way to run a function concurrently: `go f()`. Go's HTTP server already runs every request in its own goroutine, which is why data shared between requests needs care.
</details>

<details><summary>🟢 0.21 What are a queue and a database, and why does Vigil need both?</summary>

A **queue** holds work waiting to be done, in order. A **database** stores data permanently. Vigil puts incoming messages on an in-memory queue so it can answer cameras fast, and workers later write events to MongoDB so they survive restarts.
</details>

<details><summary>🟢 0.22 What is MongoDB?</summary>

A document database: it stores JSON-like documents (BSON) in collections instead of rows in tables. It's a natural fit for events, whose `meta` field has flexible keys.
</details>

<details><summary>🟢 0.23 What is git, and what are commit and push?</summary>

**Git** tracks the history of your files. A **commit** saves a snapshot locally with a message. A **push** uploads your commits to GitHub so others (and recruiters) can see them.
</details>

---

## 1. Project and architecture

<details><summary>🟢 1.1 What is Vigil, in one or two sentences?</summary>

A Go service that simulates the ingest layer of a Video Management System. Cameras send heartbeats and events over HTTP. Vigil validates them, queues them, tracks which cameras are online or offline, and stores events in MongoDB in batches, while staying up under overload and database failures.
</details>

<details><summary>🟢 1.2 What is a heartbeat and what is an event? How are they different?</summary>

- **Heartbeat:** "I'm still alive", sent every few seconds per camera. High volume, and losing one doesn't matter because another arrives soon. Kept in memory only.
- **Event:** something happened (`motion_detected`, `person_detected`). Rare and bursty, but valuable, so it must be stored in MongoDB.

Treating them differently (cheap and disposable vs. valuable and durable) drives most of the design.
</details>

<details><summary>🟢 1.3 Walk me through what happens when a camera sends an event.</summary>

1. Camera sends `POST /v1/events`.
2. The handler limits the body size, decodes the JSON and validates it. Bad input → `400`.
3. The handler tries to put the job on a bounded channel. Full → `429` immediately.
4. Otherwise it responds `202 Accepted`.
5. A worker takes the job, updates the camera's last-seen time in the sharded registry, and hands the event to the batch writer.
6. The batch writer flushes to MongoDB when the batch is full or a timer fires, whichever comes first.
</details>

<details><summary>🟢 1.4 Why doesn't the HTTP handler write to MongoDB directly?</summary>

The database is slower and less predictable than memory. If every request waited on MongoDB, one slow query would slow down every camera, and a database outage would turn into an HTTP outage. Queuing separates "accept the request" from "store the data".
</details>

<details><summary>🟡 1.5 What does "ingest layer" mean?</summary>

The front door of a data system: the part that receives raw incoming data, checks it, and passes it on to processing and storage. Its main jobs are to accept data quickly, reject bad data, and protect everything behind it from overload.
</details>

<details><summary>🟡 1.6 What is out of scope for Vigil, and why did you cut it?</summary>

Auth, TLS, UI, video streams, and (in the core) Kafka and Kubernetes. The goal is strong fundamentals and honest measurement. A small system that's measured and understood shows more than a big system copied from tutorials.
</details>

<details><summary>🔴 1.7 What delivery guarantee does Vigil give for events today?</summary>

At most once in some failure modes. `202` means "queued", not "stored". Events waiting in the in-memory queue or in an unflushed batch are lost on a hard crash (`kill -9`, power loss). Graceful shutdown flushes them. The optional Kafka stage would move this to at-least-once, with `event_id` making duplicates safe.
</details>

---

## 2. Go language fundamentals

<details><summary>🟢 2.1 What decides whether a name is exported in Go?</summary>

The first letter. `Load`, `Config`, `Heartbeat` start with uppercase, so other packages can use them. `loader`, `lookup`, `writeJSON`, `errorResponse` start with lowercase, so they're visible only inside their own package.
</details>

<details><summary>🟢 2.2 What is a package doc comment and why write one?</summary>

The comment directly above `package x`, e.g. `// Package config loads Vigil's settings from environment variables.` `go doc` and pkg.go.dev display it. It's the first thing a reader sees, and linters warn when it's missing.
</details>

<details><summary>🟢 2.3 What is a struct tag? Give an example from your code.</summary>

Metadata in backticks after a field, read by libraries through reflection. `CameraID string \`json:"camera_id"\`` tells `encoding/json` to use the key `camera_id`. `Meta ... \`json:"meta,omitempty"\`` also leaves the field out of the JSON when it's empty.
</details>

<details><summary>🟢 2.4 What is a zero value? What are the zero values of int, string, bool, time.Time, a slice, a map?</summary>

Every variable in Go starts with a defined zero value: `0`, `""`, `false`, `time.Time{}` (year 1, check with `.IsZero()`), `nil` slice, `nil` map. Your validation uses this: a missing `ts` in JSON leaves `TS` at the zero time, and `ts.IsZero()` catches it.
</details>

<details><summary>🟢 2.5 What does `any` mean?</summary>

An alias for `interface{}`: a value of any type. `writeJSON(w, status, v any)` accepts any value to encode.
</details>

<details><summary>🟢 2.6 What is a method receiver? Value receiver vs. pointer receiver?</summary>

The receiver is the value a method is called on. `func (l loader) f()` gets a **copy**. `func (l *loader) f()` gets a **pointer** to the original. Use a pointer receiver when the method must change the receiver or when the struct is large or contains a mutex.
</details>

<details><summary>🟡 2.7 In your config, what breaks if `positiveInt` uses a value receiver?</summary>

The method appends the error to a copy's `errs`, and the copy is thrown away. The original `loader` never records the error, so `Load` returns no error for `VIGIL_WORKERS=abc`. The "multiple errors" test fails, and in production the server would start silently with a default instead of the bad value. That's worse than crashing.
</details>

<details><summary>🟡 2.8 What is a slice under the hood? Why does `append` on a copied struct not update the original?</summary>

A slice is a small header: pointer to an array, length, capacity. Copying a struct copies the header. `append` may even write into the same array, but it updates only the **copy's** length. The original header still says length 0.
</details>

<details><summary>🟡 2.9 Why does `allowedEventTypes` use `map[string]bool` instead of a slice?</summary>

Map lookup is O(1) on average. Searching a slice is O(n). Also, a missing key returns the zero value `false`, so `if !allowedEventTypes[e.Type]` reads naturally with no extra "found" check.
</details>

<details><summary>🟡 2.10 What is `time.Duration`? What does `30*time.Second` evaluate to?</summary>

`time.Duration` is an `int64` counting nanoseconds. `30*time.Second` is 30,000,000,000. Typed durations prevent mixing up seconds and milliseconds, which is a common bug with plain ints.
</details>

<details><summary>🟡 2.11 Why can `got != tt.in` compare two `payload` structs in the test?</summary>

Structs are comparable with `==` when all their fields are comparable (strings, numbers, bools, pointers, ...). `payload` has a string and a bool. If it had a slice or map field, the code wouldn't compile and you'd need `reflect.DeepEqual` or `cmp.Diff`.
</details>

<details><summary>🟡 2.12 What is an interface in Go? How does a type implement one?</summary>

A set of method signatures. A type implements it **implicitly**, just by having those methods. There's no `implements` keyword. Example: `http.Handler` needs `ServeHTTP(ResponseWriter, *Request)`, and `*http.ServeMux` has it, so a mux is a handler.
</details>

<details><summary>🔴 2.13 Since Go 1.22, why is capturing `tt` inside `t.Run(func...)` in a loop safe?</summary>

Before Go 1.22, a `for` loop reused one variable for all iterations, so closures (especially parallel subtests) could all see the last value. Go 1.22 creates a new variable per iteration. Your `go.mod` says `go 1.22`, so this applies. Old code often has `tt := tt` to work around it.
</details>

---

## 3. Errors in Go

<details><summary>🟢 3.1 How does Go handle errors compared with exceptions?</summary>

Errors are ordinary values returned as the last result: `func Load() (Config, error)`. The caller checks `if err != nil`. There are no exceptions for normal failures. `panic` exists for truly unexpected states (programmer bugs), not for bad input.
</details>

<details><summary>🟢 3.2 What is a sentinel error?</summary>

A package-level error value that callers compare against, e.g. `var ErrMissingCameraID = errors.New("camera_id is required")`. Callers check `errors.Is(err, model.ErrMissingCameraID)`.
</details>

<details><summary>🟡 3.3 Why use `errors.Is` instead of `err == ErrX`?</summary>

Errors are often wrapped with extra context (`fmt.Errorf("decode: %w", err)`). `==` compares only the outer error. `errors.Is` unwraps the chain and finds the sentinel inside.
</details>

<details><summary>🟡 3.4 What's the difference between `%w` and `%v` in `fmt.Errorf`?</summary>

`%w` **wraps** the error, so `errors.Is`/`errors.As` can still find it. `%v` only formats its text, and the original error is lost. Your config uses `fmt.Errorf("invalid config: %w", err)` so callers can still inspect the inner errors.
</details>

<details><summary>🟡 3.5 What does `errors.Join` do, and why does your config use it?</summary>

It combines several errors into one (Go 1.20+). It returns `nil` if all inputs are nil, and `errors.Is` checks every joined error. Config collects **every** bad variable and reports them all at once, so the user fixes all problems in one go instead of one per restart.
</details>

<details><summary>🟡 3.6 Why does `ErrIDTooLong` use `fmt.Errorf` while the others use `errors.New`?</summary>

It includes the limit in the message (`"id longer than %d characters"`). It's still created once at package level, so it's still a single sentinel value that `errors.Is` can match.
</details>

<details><summary>🔴 3.7 Why should `Load` return an error instead of calling `log.Fatal`?</summary>

`log.Fatal` exits the process, so a test of an invalid value would kill the whole test run. Returning the error keeps `Load` testable and lets `main` decide what to do (log and exit, retry, use a fallback). Libraries report errors. Only `main` decides to exit.
</details>

---

## 4. The model package (validation)

<details><summary>🟢 4.1 Why validate input at all?</summary>

Never trust a client. Without validation, one buggy or malicious camera can send empty IDs, huge payloads or nonsense types, corrupt your data, or exhaust your memory.
</details>

<details><summary>🟢 4.2 Why are there limits like `MaxIDLen = 64` and `MaxMetaKeys = 16`?</summary>

They bound the memory and storage each message can use. Without them, one client could send a 10 MB camera ID or a map with a million keys.
</details>

<details><summary>🟡 4.3 Why does `Validate` take `now time.Time` as a parameter instead of calling `time.Now()`?</summary>

Dependency injection of the clock. Tests pass a fixed time, so results are the same on every run. With `time.Now()` inside, timestamp tests would depend on when they run, and become flaky.
</details>

<details><summary>🟡 4.4 What is `MaxClockSkew` for? Why reject future timestamps but not old ones?</summary>

Camera clocks drift, so small differences (up to 1 minute) are allowed. A timestamp far in the future is almost certainly a broken clock or bad data. Old timestamps can be legitimate, e.g. a camera that was offline sending buffered events.
</details>

<details><summary>🟡 4.5 Why is `event_id` generated by the camera and not by the server?</summary>

If the camera retries a request (timeout, `429`), it sends the same ID again. A unique index on `event_id` in MongoDB then drops the duplicate. If the server generated IDs, every retry would get a new ID and be stored twice. This is what makes retries **idempotent**.
</details>

<details><summary>🟡 4.6 Why does validation return the first error instead of all errors (unlike config)?</summary>

For a request, the first error is enough for the client to fix it, and stopping early is cheaper on a hot path that runs millions of times. Config runs once at startup, where reporting everything saves restarts. Different situations call for different tradeoffs.
</details>

<details><summary>🔴 4.7 There's an event type `"offline"` and also an offline status in the registry. What's the difference?</summary>

The event type is something a camera *reports* about itself. The registry status is something Vigil *computes* from missing heartbeats. A camera that lost power can't send an `"offline"` event, so the computed status is the reliable one. Keep the two clearly named apart in code and docs.
</details>

<details><summary>🔴 4.8 What validation is still missing that you might add?</summary>

Examples: a max length for meta keys and values (currently only the key count is limited), allowed characters in IDs, rejecting timestamps that are *too old*, and rejecting trailing data after the JSON object.
</details>

---

## 5. The config package

<details><summary>🟢 5.1 Why read configuration from environment variables?</summary>

It's the 12-factor app convention, and it's what Docker and Kubernetes expect. The same binary runs everywhere with different settings, and secrets don't go into the code.
</details>

<details><summary>🟢 5.2 What happens if a variable is unset?</summary>

The documented default is used. Your loader also treats an empty or whitespace-only value as unset, because of `strings.TrimSpace` + `== ""`.
</details>

<details><summary>🟢 5.3 What happens with `VIGIL_BATCH_INTERVAL=fast`?</summary>

`time.ParseDuration("fast")` fails, the loader records `VIGIL_BATCH_INTERVAL="fast": must be a positive duration like 30s or 200ms`, and `Load` returns an error. The server refuses to start.
</details>

<details><summary>🟡 5.4 Why is `VIGIL_WORKERS=0` rejected even though 0 is a valid number?</summary>

With zero workers, the server would accept requests into the queue and never process them. Silent failure. A value that parses but makes no sense is still invalid.
</details>

<details><summary>🟡 5.5 What does "fail fast" mean here?</summary>

Detect bad configuration at startup and refuse to run, with a clear message. The alternative is starting with a wrong value and producing a confusing bug an hour later, in production.
</details>

<details><summary>🟡 5.6 Why does the loader use `strings.TrimSpace`?</summary>

Values often get stray spaces or newlines from `.env` files, YAML or copy-paste. `" 8 "` would fail `strconv.Atoi` without trimming.
</details>

<details><summary>🔴 5.7 Your loader treats an empty value as "use the default". What's the argument against that?</summary>

Someone who writes `VIGIL_WORKERS=` probably made a mistake, and silently using 64 hides it. The stricter design separates "unset" from "set but empty" using `os.LookupEnv`, which returns `(value, found)`. Both are defensible. Know the tradeoff and why you chose yours.
</details>

<details><summary>🔴 5.8 After an error, `positiveInt` still returns the default. Why does that not matter?</summary>

Because `Load` checks `l.errs` at the end and returns `Config{}` plus the error. The placeholder value is never used. Returning the default just keeps each line simple.
</details>

<details><summary>🔴 5.9 How would you make config tests safe to run in parallel?</summary>

Make `Load` take a lookup function, e.g. `LoadFrom(getenv func(string) string)`, and pass a fake map in tests. Then no test touches the real process environment. It's the same idea as passing `now` into `Validate`.
</details>

---

## 6. HTTP and `net/http`

<details><summary>🟢 6.1 What's the order of an HTTP response?</summary>

Status line → headers → body.
</details>

<details><summary>🟢 6.2 What do these status codes mean in Vigil: 200, 202, 400, 404, 405, 429, 503?</summary>

- **200 OK:** done (health checks, queries)
- **202 Accepted:** queued for processing, not finished
- **400 Bad Request:** invalid input
- **404 Not Found:** no such path or camera
- **405 Method Not Allowed:** path exists, wrong method
- **429 Too Many Requests:** queue full, back off
- **503 Service Unavailable:** not ready (readiness check)
</details>

<details><summary>🟢 6.3 Why `202 Accepted` and not `201 Created` for ingest?</summary>

Ingest is asynchronous. When the response goes out, the event is only queued, not stored. `202` tells the client the truth.
</details>

<details><summary>🟢 6.4 What is `Content-Type: application/json` for?</summary>

It tells the client how to interpret the body bytes. Clients and tools (browsers, curl, HTTP libraries) use it to decide how to parse the response.
</details>

<details><summary>🟡 6.5 In `writeJSON`, why must the header be set before `WriteHeader`?</summary>

`WriteHeader` sends the status and headers. Header changes afterwards are silently ignored, so `Content-Type` would be missing. This is one of the most common `net/http` bugs.
</details>

<details><summary>🟡 6.6 What happens if a handler doesn't call `WriteHeader` at all?</summary>

The first `Write` automatically sends `200 OK`. That's also why `httptest.ResponseRecorder` reports 200 by default.
</details>

<details><summary>🟡 6.7 What does "superfluous response.WriteHeader call" mean?</summary>

`WriteHeader` was called twice. Two code paths both tried to respond, usually because of a missing `return` after `writeError(...)`. Only the first call has an effect.
</details>

<details><summary>🟡 6.8 If JSON encoding fails in `writeJSON`, why can't you change the status to 500?</summary>

The status was already sent before encoding started. HTTP has no way to take it back. The best you can do is log the failure so it's visible.
</details>

<details><summary>🟡 6.9 Why use `json.NewEncoder(w).Encode(v)` instead of `json.Marshal` and then `w.Write`?</summary>

The encoder writes directly to the response, with no intermediate `[]byte` in your code. It's shorter and idiomatic. One difference: `Encode` adds a trailing newline. `Marshal` gives you the bytes first, which is useful if you want to know the size or fail before sending headers.
</details>

<details><summary>🔴 6.10 When encoding fails, does the client receive half a JSON object?</summary>

No. `json.Encoder` builds the whole encoding in memory first and writes only if it succeeds. So the body is empty, and your encode-failure test checks exactly that.
</details>

<details><summary>🔴 6.11 How would you make `writeJSON` able to return a 500 if encoding fails?</summary>

Encode into a buffer first (`json.Marshal`). If it fails, send 500. If it succeeds, set headers, call `WriteHeader`, and write the bytes. The cost is an extra copy in memory for every response.
</details>

<details><summary>🔴 6.12 Why does every Vigil error use the same `{"error": "..."}` shape?</summary>

It's an API contract. Clients (your simulator, future services) parse errors one way. Inconsistent shapes force special cases in every client.
</details>

---

## 7. Router and `/healthz`

<details><summary>🟢 7.1 What does the pattern `"GET /healthz"` mean?</summary>

Only GET requests to exactly `/healthz` match. Go 1.22 added method (and wildcard) patterns to `http.ServeMux`. A GET route also accepts HEAD.
</details>

<details><summary>🟢 7.2 What is liveness? What does `/healthz` check?</summary>

Liveness answers "is the process alive?" `/healthz` checks nothing else, returning 200 `{"status":"ok"}` whenever the process can answer HTTP.
</details>

<details><summary>🟡 7.3 Who returns 405 for `POST /healthz`, your code or `ServeMux`?</summary>

`ServeMux`. When a path matches but the method doesn't, it returns 405 automatically and sets an `Allow` header listing the allowed methods. Your code never runs.
</details>

<details><summary>🟡 7.4 Why must `/healthz` not check MongoDB?</summary>

Kubernetes restarts pods that fail liveness. If liveness checked the database, a database outage would make Kubernetes restart every healthy Vigil pod. That makes things worse and fixes nothing. Dependency checks belong in readiness (`/readyz`).
</details>

<details><summary>🟡 7.5 Why does `Routes()` return `http.Handler` instead of `*http.ServeMux`?</summary>

Returning the interface hides the implementation. Later you can wrap the mux in middleware (logging, panic recovery, metrics) and return that, without changing any callers.
</details>

<details><summary>🟡 7.6 Why have a `Handler` struct when it has no fields yet?</summary>

It will hold dependencies: the clock, the queue, the registry. Handlers become methods that use those fields, so there are no global variables, and tests can pass in fakes.
</details>

<details><summary>🟡 7.7 Why do the tests call `Routes()` instead of the healthz method directly?</summary>

To test the routing too. A typo like `"GET /healtz"` would pass a direct method test but fail a test through the router.
</details>

<details><summary>🔴 7.8 What happens if you register `"/healthz"` without a method?</summary>

It matches every method, so `POST /healthz` returns 200 instead of 405. Your 405 test catches this.
</details>

<details><summary>🔴 7.9 What did people use before Go 1.22 for method routing, and why don't you need it?</summary>

Third-party routers such as gorilla/mux or chi, or manual `if r.Method != ...` checks. Go 1.22's `ServeMux` handles methods and path wildcards (`{id}`, read with `r.PathValue("id")`), which supports the "standard library first" decision.
</details>

---

## 8. Testing in Go

<details><summary>🟢 8.1 How does Go find tests?</summary>

Files ending in `_test.go`, with functions named `TestXxx(t *testing.T)`. Run them with `go test ./...`.
</details>

<details><summary>🟢 8.2 What is a table-driven test?</summary>

A slice of test cases (input + expected output) and one loop that runs them all. Adding a case is one line, and all cases share the same checking logic. Every test file in Vigil uses this pattern.
</details>

<details><summary>🟢 8.3 What does `t.Run` do?</summary>

Runs a named subtest. Failures name the exact case, e.g. `TestWriteError/empty_message`, and you can run one case with `go test -run 'TestWriteError/empty'`.
</details>

<details><summary>🟢 8.4 `t.Errorf` vs `t.Fatalf`?</summary>

`Errorf` records a failure and continues, so you see every problem at once. `Fatalf` stops the current (sub)test immediately. Use `Fatalf` when later checks make no sense, e.g. after the body failed to decode.
</details>

<details><summary>🟡 8.5 What is `httptest.NewRecorder`?</summary>

A fake `http.ResponseWriter` that records the status (`rec.Code`), headers (`rec.Header()`) and body (`rec.Body`). You can test response code without starting a server or opening a network port.
</details>

<details><summary>🟡 8.6 What is a white-box test? Are your api tests white-box?</summary>

A test in the same package as the code (`package api`), so it can call unexported functions like `writeJSON`. Yes. A black-box test uses `package api_test` and can only use exported names.
</details>

<details><summary>🟡 8.7 Why does `TestWriteError` decode the body into a map instead of `errorResponse`?</summary>

To check the exact JSON key. If the tag changed to `json:"message"`, decoding into `errorResponse` would just leave the field empty, while the map shows the real key. `len(got) != 1` also rules out extra keys. The test checks the contract clients rely on.
</details>

<details><summary>🟡 8.8 What does `t.Setenv` do?</summary>

Sets an environment variable for the current test and restores the previous value when the test ends, so tests don't leak settings into each other.
</details>

<details><summary>🟡 8.9 Why can't the config tests call `t.Parallel()`?</summary>

Environment variables belong to the whole process. Parallel tests would overwrite each other's values and pass or fail at random. Go enforces this: a test using both `t.Setenv` and `t.Parallel()` fails.
</details>

<details><summary>🟡 8.10 Why did the encode-failure test switch from `StatusOK` to `StatusAccepted`?</summary>

A recorder reports 200 by default, even if `WriteHeader` never ran. Checking for 200 couldn't detect a missing `WriteHeader` call. 202 only appears if `WriteHeader(202)` really ran.
</details>

<details><summary>🔴 8.11 What's the general lesson from 8.10?</summary>

A test is only useful if it can fail. For each assertion, ask "if the code were broken, would this line catch it?" A test that passes no matter what gives false confidence.
</details>

<details><summary>🔴 8.12 Why test the "impossible" encode-failure path at all?</summary>

Error paths are where bugs hide, because they rarely run. Testing them proves the code behaves sensibly when things go wrong (status kept, error logged, no partial body). Testing failure paths is a sign of careful engineering.
</details>

<details><summary>🔴 8.13 What is `go test -race` and what does it catch?</summary>

It builds the code with the race detector, which reports when two goroutines access the same memory at the same time and at least one access is a write, without synchronization. It finds races only in code paths that actually run, so tests must exercise concurrency. It matters a lot once the worker pool arrives.
</details>

---

## 9. Tooling and workflow

<details><summary>🟢 9.1 What is `gofmt` and why is it non-negotiable?</summary>

The standard Go formatter. All Go code is formatted the same way, so reviewers read logic instead of style. Unformatted Go code looks inexperienced. Run it on save in your editor and you never think about it.
</details>

<details><summary>🟢 9.2 What does `go vet` do?</summary>

Static checks for likely bugs: wrong `Printf` format verbs, copied mutexes, unreachable code, bad struct tags, and more.
</details>

<details><summary>🟢 9.3 What is `go.mod`? What does `module github.com/man-singh-dev/vigil` mean?</summary>

`go.mod` defines the module: its import path and minimum Go version, and later its dependencies. Packages inside are imported as `github.com/man-singh-dev/vigil/internal/model`.
</details>

<details><summary>🟡 9.4 What does the `internal/` directory do in Go?</summary>

The Go toolchain allows packages under `internal/` to be imported only by code inside the same module. It lets you change internals freely without breaking anyone outside.
</details>

<details><summary>🟡 9.5 What does the `go 1.22` line in `go.mod` affect?</summary>

The minimum Go version and the language semantics, e.g. the per-iteration loop variables from Go 1.22. Newer toolchains still compile it with 1.22 rules.
</details>

<details><summary>🟡 9.6 Why keep `CLAUDE.md` out of git?</summary>

It's personal tooling instructions, not part of the project. `.gitignore` keeps it local. If a file was committed before being ignored, `git rm --cached <file>` stops tracking it without deleting it.
</details>

<details><summary>🟡 9.7 What makes a good commit?</summary>

One logical change, tests passing, code formatted, and a message saying what and why, e.g. `api: add router and /healthz`. Small commits are easy to review and easy to revert.
</details>

<details><summary>🔴 9.8 What will `go.sum` be for (it arrives with the MongoDB driver)?</summary>

It records cryptographic checksums of every dependency version, so builds are reproducible and tampered downloads are detected. Commit it together with `go.mod`.
</details>

<details><summary>🟢 9.9 Why does `curl` in Windows PowerShell ask for a `Uri`?</summary>

In Windows PowerShell, `curl` is an alias for PowerShell's own `Invoke-WebRequest` command, which takes different arguments. Type `curl.exe` to run the real curl that ships with Windows 10 and 11.
</details>

<details><summary>🟡 9.10 How do environment variables differ between bash and PowerShell?</summary>

Bash: `VIGIL_WORKERS=abc go run ./cmd/vigil` sets the variable **for that one command only**. PowerShell: `$env:VIGIL_WORKERS = "abc"` sets it **for the rest of the terminal session**, so you must remove it afterwards with `Remove-Item Env:VIGIL_WORKERS`. Forgetting leaves every later run in that window broken.
</details>

<details><summary>🟡 9.11 Why send JSON from a file (`--data-binary "@file.json"`) instead of typing it in the command?</summary>

Shells treat quotes specially, and PowerShell and bash do it differently, so inline JSON often arrives broken. A file sends the exact bytes. `--data-binary` sends them unchanged; plain `-d` can strip newlines.
</details>

---

## 10. Request decoding (`POST /v1/heartbeat`)

<details><summary>🟢 10.1 What does the heartbeat handler do, step by step?</summary>

1. Limit the body to 1 MB (`MaxBytesReader`).
2. Decode exactly one JSON object into `model.Heartbeat`, rejecting unknown fields and trailing data.
3. Call `hb.Validate(h.now())`.
4. Any failure → `writeError` with 400 (or 413 if the body is too big), then `return`.
5. Success → log it with `slog` and respond `202 {"status":"accepted"}`.
</details>

<details><summary>🟢 10.2 What is `http.MaxBytesReader` and why is it needed?</summary>

It wraps the request body and returns an error once more than N bytes have been read. Without it, a client could send a 5 GB body and the server would try to read all of it into memory. It's the same "never trust the client" idea as `MaxIDLen`.
</details>

<details><summary>🟢 10.3 What does `1 << 20` mean?</summary>

1 shifted left by 20 bits = 2^20 = 1,048,576 bytes = 1 MiB. Bit shifts are a common way to write powers of two for sizes.
</details>

<details><summary>🟢 10.4 What does `DisallowUnknownFields` do?</summary>

It makes decoding fail when the JSON has a key that doesn't exist in the struct. `{"camera_Id":"cam-1"}` (wrong capital letter) becomes a clear `unknown field "camera_Id"` error instead of a confusing `camera_id is required`.
</details>

<details><summary>🟢 10.5 Why 413 for a big body and not 400?</summary>

They're different problems with different fixes. 413 Request Entity Too Large means "send less". 400 means "your data is malformed". The right code tells the client what to fix.
</details>

<details><summary>🟡 10.6 Why does `{"camera_id":"a"}{"junk":1}` need special handling?</summary>

`Decode` reads only the **first** JSON value and stops, so the junk would be silently ignored. The handler calls `Decode` a second time and requires `io.EOF` (nothing left). Anything else means extra data → 400.
</details>

<details><summary>🟡 10.7 Does trailing whitespace or a newline after the JSON fail that check?</summary>

No. The decoder skips whitespace between values, so the second `Decode` still reaches `io.EOF`. Clients like curl often add a trailing newline, and it's correctly accepted.
</details>

<details><summary>🟡 10.8 What's the difference between `errors.Is` and `errors.As`?</summary>

`errors.Is(err, target)` checks whether a **specific value** is in the chain (sentinels like `io.EOF`, `ErrMissingCameraID`). `errors.As(err, &target)` checks whether an error of a **type** is in the chain and, if so, stores it in `target` so you can read its fields (like `syntaxErr.Offset`).
</details>

<details><summary>🟡 10.9 Why is `errors.As` used for `*http.MaxBytesError` and `*json.SyntaxError`?</summary>

They're error **types**, not single values. Each one carries data (the limit, the byte offset), so there's no one value to compare against. `errors.As` finds them by type and gives you access to their fields.
</details>

<details><summary>🟡 10.10 Why does `describeDecodeError` check `MaxBytesError` first?</summary>

When the size limit is hit, the decoder may also report it as a broken or early-ending JSON. Checking the size error first makes sure a too-big body gets 413, not a misleading "malformed JSON". The order of `switch` cases matters.
</details>

<details><summary>🟡 10.11 Empty body: which error does `Decode` return and what does the client see?</summary>

`io.EOF`, because there was no value at all. The client gets `400 request body is empty`. A body that starts but ends early (`{"camera_id":`) returns `io.ErrUnexpectedEOF` → "body ended early".
</details>

<details><summary>🟡 10.12 What is `json.UnmarshalTypeError`? Give an example request.</summary>

The JSON value has the wrong type for the Go field, e.g. `{"camera_id": 123}` where a string is expected. The handler reports `field "camera_id" has the wrong type`.
</details>

<details><summary>🟡 10.13 What does `dec.Decode(&struct{}{})` mean?</summary>

`struct{}{}` is a value of the empty struct type, which has no fields and uses no memory. Decoding into it is a cheap way to ask "is there another JSON value?" without keeping its contents.
</details>

<details><summary>🟡 10.14 Why does `decodeJSON` take `dst any` and a pointer (`&hb`)?</summary>

`any` lets one helper decode heartbeats, events, or anything else. It must be a pointer because the decoder has to fill in the caller's variable. Passing `hb` by value would fill a copy, and the caller would see nothing (the same idea as value vs. pointer receivers).
</details>

<details><summary>🟡 10.15 `decodeJSON` returns `(status, msg, ok)` instead of writing the response. Why is that a good split?</summary>

The helper only decides **what** went wrong. The handler decides **how to respond**. This keeps the helper easy to test and reuse, and each handler has a single place where it writes the response. (Its doc comment still says it "writes an error to w", which no longer matches the code. Comments that disagree with the code are a common review comment.)
</details>

<details><summary>🟡 10.16 What does `slog.Info("heartbeat received", "camera_id", hb.CameraID, "ts", hb.TS)` produce, and why is it better than `fmt.Println`?</summary>

A structured log record: a message plus key/value pairs. With a JSON handler it becomes `{"msg":"heartbeat received","camera_id":"cam-1",...}`. Log tools can then filter by `camera_id`, which free-text lines don't allow.
</details>

<details><summary>🟡 10.17 What JSON format does `time.Time` expect for `ts`?</summary>

RFC 3339, e.g. `"2026-12-08T10:00:00Z"` or with an offset like `+05:30`. Anything else (`"yesterday"`, `"08/12/2026"`) fails decoding, and your handler returns the generic `invalid JSON body`.
</details>

<details><summary>🟡 10.18 `mux.HandleFunc("GET /healthz", h.handleHealthz)`: what is `h.handleHealthz` here?</summary>

A **method value**: the method bound to that specific `h`. It has the signature `func(http.ResponseWriter, *http.Request)`, which is what `HandleFunc` needs, and it still has access to `h`'s fields (like `h.now`).
</details>

<details><summary>🔴 10.19 The unknown-field case matches on error text (`strings.HasPrefix`). Why, and what's the risk?</summary>

`encoding/json` has no typed error for unknown fields, so matching the message is the only option. The risk is that a future Go version could change the wording. The case would then fall through to `invalid JSON body`. That's still a 400, so nothing dangerous happens, but the message gets less helpful. Your tests would catch the change.
</details>

<details><summary>🔴 10.20 Why respond 202 when nothing is queued yet?</summary>

The API contract is set now and doesn't change when the queue arrives in Step 1.11. Clients built today already treat the response as "accepted, not stored", which will be true once the queue exists.
</details>

<details><summary>🔴 10.21 What's the risk of returning raw decoder error text to clients?</summary>

Internal messages can expose implementation details (Go type names, struct names) and make your API's error messages unstable. Your handler maps each case to a short, stable message of your own, and only falls back to a generic one.
</details>

<details><summary>🔴 10.22 Go convention: what should a doc comment on an exported name start with?</summary>

The name itself: `// Handler holds ...`, not `// handler holds ...`. `go doc` and linters expect this. Your `Handler` comment starts with lowercase, which is a small fix.
</details>

---

## 11. The events endpoint and code reuse

<details><summary>🟢 11.1 What does `POST /v1/events` do?</summary>

Accepts one event from a camera (e.g. `motion_detected`): decodes it with the shared `decodeJSON`, validates it with `ev.Validate(h.now())`, logs it, and responds `202 {"status":"accepted"}`. Bad input gets a 400 (or 413 for a big body).
</details>

<details><summary>🟢 11.2 Show a valid event request body.</summary>

```json
{"event_id": "evt-1", "camera_id": "cam-1", "type": "motion_detected",
 "ts": "2026-12-08T10:00:00Z", "meta": {"zone": "entrance"}}
```
`meta` is optional; the rest is required.
</details>

<details><summary>🟢 11.3 Which event types are allowed?</summary>

`motion_detected`, `person_detected`, `tamper`, `offline`, defined in `allowedEventTypes` in the model package. Anything else gets `400 unknown event type`.
</details>

<details><summary>🟢 11.4 What is the `/v1/` in the path for?</summary>

API **versioning**. If you ever need a breaking change (renaming a field, changing a response), you add `/v2/` and old cameras keep working on `/v1/`. Cameras in the field can't all be updated at once, so this matters a lot for device APIs.
</details>

<details><summary>🟢 11.5 Why is the events handler almost identical to the heartbeat handler?</summary>

Both follow the same flow: decode → validate → respond. All the tricky decoding work lives in `decodeJSON`, so each handler is about 15 lines. That's the payoff of building the helper well in Step 1.4.
</details>

<details><summary>🟢 11.6 What does DRY mean?</summary>

"Don't Repeat Yourself": keep each piece of logic in one place. If decoding were copied into both handlers, a bug fix in one could be forgotten in the other.
</details>

<details><summary>🟡 11.7 The two handlers still repeat about 10 lines. Is that a DRY violation you should fix?</summary>

Not necessarily. A little repetition that reads clearly is often better than a clever abstraction. Go culture leans this way ("a little copying is better than a little dependency"). Extract shared code when the duplicated part is tricky (decoding was) or when a third copy appears, not before.
</details>

<details><summary>🟡 11.8 Where is each kind of check done for an event?</summary>

- **Size, JSON syntax, unknown fields, wrong types** → `decodeJSON` (transport-level: "is this valid JSON of the right shape?").
- **Business rules** (`event_id` required, allowed types, meta key count, timestamp skew) → `Validate` in `model` ("does this make sense for Vigil?").
- The **handler** only connects them and picks the response.
</details>

<details><summary>🟡 11.9 Why is "unknown event type" checked in `Validate` and not in `decodeJSON`?</summary>

`decodeJSON` is generic: it knows nothing about events. Allowed types are a business rule, which belongs with the `Event` type in `model`. That way any future entry point (Kafka consumer, gRPC) gets the same rule by calling `Validate`.
</details>

<details><summary>🟡 11.10 What happens with `"meta": {"zone": 5}`? Where is it caught?</summary>

`Meta` is `map[string]string`, so the number `5` can't be decoded into a string. The decoder returns a `*json.UnmarshalTypeError`, `describeDecodeError` catches it, and the client gets 400 with a "wrong type" message. It's caught in decoding, before `Validate` runs.
</details>

<details><summary>🟡 11.11 Why log `event_id` but not the whole `meta` map?</summary>

`event_id` lets you trace one event across logs (received → queued → stored), and it's small. `meta` is client-controlled: it could be large (up to 16 keys of any length) or contain data you shouldn't keep in logs. Log what you need to debug, not everything.
</details>

<details><summary>🟡 11.12 Why test `GET /v1/events` returning 405?</summary>

It proves the route was registered with the `POST` method. If someone registered `"/v1/events"` without a method, GET would be accepted, and this test would catch it.
</details>

<details><summary>🟡 11.13 The tests build bodies with a helper (`eventJSON`) and `fmt.Sprintf("%q", ...)`. Why?</summary>

The helper removes repetition from the test table, so each case shows only what's different. `%q` writes a Go-quoted string, which for simple IDs is also valid JSON, so the values are quoted correctly. (For arbitrary strings, `json.Marshal` is the fully safe way.)
</details>

<details><summary>🟡 11.14 What is an "API contract"?</summary>

The promise your API makes to clients: paths, methods, request fields, response shapes, status codes. Clients are built on it. Changing it (e.g. renaming `camera_id`) breaks them, which is why you version (`/v1/`) and test responses exactly.
</details>

<details><summary>🔴 11.15 A camera sends the same event twice (a retry after a timeout). What happens today, and what will happen later?</summary>

Today: both are accepted and logged; nothing is stored yet. Later: both go to MongoDB, and the unique index on `event_id` rejects the second insert. Vigil treats that duplicate-key error as success, so the event is stored once. That's **idempotency**, and it's why `event_id` comes from the camera.
</details>

<details><summary>🔴 11.16 What happens if two different cameras send the same `event_id`?</summary>

With a unique index on `event_id` alone, the second would be dropped as a "duplicate", which is real data loss. Fixes: make IDs globally unique (UUIDs), or make the unique index on `(camera_id, event_id)` instead. Good to raise in an interview as a known edge case.
</details>

<details><summary>🔴 11.17 Why one event per request? What's the alternative?</summary>

One per request is simple and easy to validate. The alternative is a batch endpoint that accepts an array of events. That saves HTTP overhead at high volume but raises hard questions: if 3 of 100 events are invalid, do you reject all, or accept 97 and report 3? Many real ingest APIs offer batches with per-item results. It's a reasonable later extension.
</details>

<details><summary>🔴 11.18 Does Vigil keep events in order?</summary>

No guarantee. HTTP requests can arrive out of order, and multiple workers process concurrently. Each event carries its camera's `ts`, so readers can sort by time. The optional Kafka stage would add ordering per camera (key = `camera_id`), never global ordering.
</details>

<details><summary>🔴 11.19 JSON is slow and verbose compared to what? Why keep it?</summary>

Binary formats like Protocol Buffers (used by gRPC) are smaller and faster to parse. JSON is easy to debug with curl, readable in logs, and every client supports it. Switch only when profiling shows JSON decoding is a real bottleneck. That's what Stage 4 measures, and gRPC is in your stretch goals.
</details>

<details><summary>🔴 11.20 `ts` is set by the camera. What can go wrong, and how does Vigil limit it?</summary>

Camera clocks drift or are wrong. Vigil rejects timestamps more than 1 minute in the future (`MaxClockSkew`), keeps the camera's `ts` as "when it happened", and (from Stage 2) uses the server's receive time for "last seen". Two different times for two different questions.
</details>

<details><summary>🔴 11.21 Why is it fine that `handleEvent` isn't exported?</summary>

Only `Routes()` needs it, and it's in the same package. Keeping it unexported means the public surface of `api` is just `NewHandler` and `Routes`, so you can rename or restructure handlers without breaking any other package.
</details>

---

## 12. The server entrypoint and timeouts

<details><summary>🟢 12.1 What does `cmd/vigil/main.go` do?</summary>

It's the program's starting point. It sets up JSON logging, loads the config (exiting if it's invalid), builds the API handler, creates an `http.Server` with timeouts, and starts listening for requests.
</details>

<details><summary>🟢 12.2 Why is it in `cmd/vigil/` and not in the repo root?</summary>

Go convention: each program (binary) gets a folder under `cmd/`. Vigil will have several: `cmd/vigil` (server), `cmd/camsim` (simulator, latency stats), `internal/registry`, maybe `cmd/consumer`. Shared code lives in `internal/`, so `main.go` stays small.
</details>

<details><summary>🟢 12.3 What is `package main` and `func main()`?</summary>

`package main` tells Go this package builds an executable program, not a library. `func main()` is where the program starts. When `main` returns, the program ends.
</details>

<details><summary>🟢 12.4 What is an exit code? What do 0 and 1 mean?</summary>

A number a program returns to whatever started it. 0 means success, anything else means failure. Docker, Kubernetes, CI pipelines and scripts read it to decide whether something went wrong. Vigil exits with 1 when config is invalid.
</details>

<details><summary>🟢 12.5 What's the difference between `go run ./cmd/vigil` and `go build ./cmd/vigil`?</summary>

`go run` compiles to a temporary location and runs it right away, for development. `go build` produces a binary file (`vigil.exe` on Windows) you can run or ship.
</details>

<details><summary>🟢 12.6 What is a timeout?</summary>

A limit on how long something may take. When it's exceeded, the operation is stopped. Without timeouts, one slow or malicious client can hold server resources forever.
</details>

<details><summary>🟡 12.7 Why build an `http.Server` struct instead of calling `http.ListenAndServe(addr, handler)`?</summary>

`http.ListenAndServe` creates a server with **no timeouts at all**. Building the struct yourself lets you set timeouts, and you need the struct to call `Shutdown` for graceful shutdown in the next step.
</details>

<details><summary>🟡 12.8 What is a slowloris attack? Which timeout stops it?</summary>

The attacker opens many connections and sends request headers extremely slowly, a byte every few seconds, so the server keeps each connection open waiting. Eventually it runs out of connections and real clients can't get in. `ReadHeaderTimeout` closes connections that don't finish their headers in time (5s in Vigil).
</details>

<details><summary>🟡 12.9 What do `ReadTimeout`, `WriteTimeout` and `IdleTimeout` each limit?</summary>

- **`ReadTimeout`:** time to read the whole request, headers and body. Stops clients that send bodies very slowly.
- **`WriteTimeout`:** time to write the response. Stops clients that read very slowly from holding the handler.
- **`IdleTimeout`:** how long a keep-alive connection may sit unused between requests. Stops idle connections piling up.
</details>

<details><summary>🟡 12.10 What is HTTP keep-alive?</summary>

Reusing one TCP connection for many requests instead of opening a new one each time. It saves the cost of the connection handshake. Cameras sending heartbeats every few seconds benefit a lot. `IdleTimeout` decides how long an unused connection stays open.
</details>

<details><summary>🟡 12.11 Why put the setup in `run() error` and keep `main()` tiny?</summary>

`main` can't return an error, and `os.Exit` skips deferred functions. With `run() error`, the setup uses normal error returns and `defer` works for cleanup. `main` just does: if `run()` returns an error, log it and `os.Exit(1)`. It also makes the setup easier to test.
</details>

<details><summary>🟡 12.12 Why is `os.Exit` dangerous inside functions that use `defer`?</summary>

`os.Exit` ends the process immediately. Deferred calls (closing files, flushing buffers, disconnecting from the database) never run. That's why only `main` should call it, after `run` has returned and its defers have finished.
</details>

<details><summary>🟡 12.13 What does `slog.SetDefault` do, and why call it in `main`?</summary>

It replaces the logger that package-level calls like `slog.Info` use. Calling it in `main` turns every log line in the program into JSON, without changing any handler code. Configuration lives in one place.
</details>

<details><summary>🟡 12.14 Why JSON logs instead of plain text?</summary>

Log systems (Loki, Elasticsearch, CloudWatch) can parse JSON fields and filter by them, e.g. "every log line for `camera_id=cam-1`". Plain text needs fragile pattern matching. Text is nicer to read locally; JSON is better in production.
</details>

<details><summary>🟡 12.15 Why do the timeouts live in named constants?</summary>

A name explains the value (`readHeaderTimeout` vs. a bare `5 * time.Second`), there's one place to change it, and reviewers can see all limits together. Named constants instead of unexplained numbers ("magic numbers") are a basic code quality habit.
</details>

<details><summary>🟡 12.16 You send `"ts":"2026-12-08T22:00:00Z"` at 10 PM India time. Why does Vigil reject it?</summary>

`Z` means UTC. 10 PM in India is 4:30 PM UTC, so that timestamp is 5.5 hours in the future, far beyond `MaxClockSkew` (1 minute). Timestamps in APIs are almost always UTC. Mixing up local time and UTC is one of the most common real bugs.
</details>

<details><summary>🟡 12.17 What does "address already in use" mean?</summary>

Another process is already listening on that port, often an old Vigil still running in another terminal. Only one process can listen on a given port and address at a time. Stop the old one, or change `VIGIL_ADDR`.
</details>

<details><summary>🔴 12.18 Could `WriteTimeout` (10s) cut off a legitimate request?</summary>

Yes, if a handler takes longer than 10 seconds. Vigil's handlers only validate and queue, so they finish in microseconds, and 10s is generous. A service with slow endpoints (big downloads, streaming) would need a longer timeout or per-request deadlines. Timeouts must fit what the endpoint actually does.
</details>

<details><summary>🔴 12.19 What happens right now when you press Ctrl+C?</summary>

The process is killed immediately. Requests being handled at that moment are cut off and clients see connection errors. Fine for development, unacceptable for production deployments. Step 1.7 adds graceful shutdown to fix it.
</details>

<details><summary>🔴 12.20 Why is `ReadHeaderTimeout` shorter than `ReadTimeout`?</summary>

Headers are small and should arrive almost instantly, so a short limit catches slowloris quickly. The body can legitimately take longer on a slow network, so it gets a bigger allowance. If `ReadHeaderTimeout` is zero, Go falls back to `ReadTimeout`, so setting both explicitly makes the intent clear.
</details>

<details><summary>🔴 12.21 Why does `main` exit with a status code when config is invalid, instead of starting with defaults?</summary>

Fail fast. Kubernetes or Docker sees the non-zero exit and reports the container as failing, so the bad config is noticed and fixed right away. Starting quietly with defaults would hide the mistake until it caused a confusing problem later.
</details>

<details><summary>🟡 12.22 In your `main.go`, why is `slog.SetDefault` called in `main()` before `run()`, not inside `run()`?</summary>

So that **every** log line is JSON, including the error from a failed startup. If the logger were set inside `run()` after `config.Load()`, a config error would be logged by the default text logger, and log tools expecting JSON couldn't parse it.
</details>

<details><summary>🟡 12.23 Why does `run()` return `fmt.Errorf("load config: %w", err)` instead of just `err`?</summary>

The prefix says **where** it failed. The final log reads `load config: invalid config: VIGIL_WORKERS="abc": must be a positive integer`, which reads like a path from the outside in. `%w` keeps the original error inside, so `errors.Is` still works. The same applies to `serve: %w`.
</details>

<details><summary>🔴 12.24 `srv.ListenAndServe()` always returns a non-nil error. So is `return nil` at the end of your `run()` ever reached?</summary>

No. `ListenAndServe` blocks until the server stops, then returns an error (a real failure, or `http.ErrServerClosed` after `Shutdown`). `return nil` is there because Go requires every path of a function with results to return. In Step 1.7, `ErrServerClosed` becomes the normal "stopped cleanly" case, and `run()` will return `nil` for it.
</details>

---

## 13. Graceful shutdown: goroutines, channels, select, context

This step introduces Go's core concurrency tools. They come back in almost every later step (worker pool, registry, batch writer), so this section goes deep.

### 13A. Concurrency basics

<details><summary>🟢 13.1 What is a goroutine? How do you start one?</summary>

A function running concurrently with the rest of the program, managed by the Go runtime. Start one by putting `go` before a call: `go func() { errCh <- srv.Serve(ln) }()`. It starts with a few KB of stack, so you can run hundreds of thousands. Operating-system threads cost far more.
</details>

<details><summary>🟢 13.2 What does "blocking" mean?</summary>

A call that doesn't return until something happens. `srv.Serve(ln)` blocks while the server runs, which can be hours. That's why it runs in its own goroutine: so `serve` can wait for a shutdown signal at the same time.
</details>

<details><summary>🟢 13.3 What is a channel?</summary>

A typed pipe for sending values between goroutines. `errCh := make(chan error, 1)` makes a channel of errors. `errCh <- err` sends; `err := <-errCh` receives. Channels both pass data and synchronize: a receive waits until a value arrives.
</details>

<details><summary>🟢 13.4 Unbuffered vs. buffered channel?</summary>

- **Unbuffered** (`make(chan T)`): a send waits until another goroutine receives. Sender and receiver meet at the same moment.
- **Buffered** (`make(chan T, n)`): up to `n` sends succeed without a receiver. The send waits only when the buffer is full.
</details>

<details><summary>🟢 13.5 What does `select` do?</summary>

Waits on several channel operations at once and runs whichever is ready first. In `serve`, it waits for either "Serve stopped on its own" (`<-errCh`) or "shutdown requested" (`<-ctx.Done()`).
</details>

<details><summary>🟢 13.6 What is `struct{}` and why use `chan struct{}` for `started`?</summary>

`struct{}` is a type with no fields that uses zero bytes. `chan struct{}` carries no data, only the **event** that something happened. Closing it is a common way to signal "it happened" to anyone waiting.
</details>

<details><summary>🟢 13.7 What happens when you receive from a closed channel?</summary>

The receive returns immediately with the zero value. That's why `close(started)` works as a broadcast: every goroutine waiting on `<-started` wakes up at once, and any later receive also returns immediately.
</details>

### 13B. Signals and context

<details><summary>🟢 13.8 What is a signal? What are SIGINT and SIGTERM?</summary>

A message the operating system sends to a process. **SIGINT** (`os.Interrupt`) is sent when you press Ctrl+C. **SIGTERM** is the standard polite "please stop" from tools such as Docker, Kubernetes and systemd. Both can be caught so the program cleans up first. **SIGKILL** (`kill -9`) can't be caught; the process just dies.
</details>

<details><summary>🟢 13.9 What is a `context.Context`?</summary>

Go's standard way to carry a **cancellation signal** (and optionally a deadline) through code. Functions that might take a long time take a `ctx` first and stop when `ctx.Done()` is closed. You'll pass one to nearly everything from now on: workers, database calls, HTTP requests.
</details>

<details><summary>🟢 13.10 What does `signal.NotifyContext` do?</summary>

It returns a context that's canceled when the process receives one of the listed signals (here Ctrl+C or SIGTERM), plus a `stop` function. It turns an OS signal into the context cancellation the rest of your code already understands.
</details>

<details><summary>🟡 13.11 Why `defer stop()` after `signal.NotifyContext`?</summary>

`stop` unregisters the signal handling and releases its resources. Without it, Go keeps catching those signals for this context even after you no longer care. Forgetting it is flagged by `go vet` for some context functions, and it's a habit to always pair them.
</details>

<details><summary>🟡 13.12 What do `context.Background()`, `WithCancel` and `WithTimeout` give you?</summary>

- **`Background()`:** an empty root context that's never canceled. The starting point.
- **`WithCancel(parent)`:** a child you can cancel by calling the returned `cancel()`. The test uses this to simulate Ctrl+C.
- **`WithTimeout(parent, d)`:** a child that's canceled automatically after `d`. `serve` uses it to give shutdown at most 10 seconds.

Canceling a parent cancels all its children, never the reverse.
</details>

<details><summary>🟡 13.13 Why always `defer cancel()` after `WithTimeout`/`WithCancel`?</summary>

The context holds a timer and is linked to its parent until canceled. Calling `cancel` releases them right away instead of waiting for the timeout. `go vet` warns when you discard a cancel function.
</details>

<details><summary>🟡 13.14 Which signals work on Windows?</summary>

Ctrl+C arrives as `os.Interrupt`. Windows has no real SIGTERM delivery, but `syscall.SIGTERM` exists in Go on Windows, so the code compiles and runs. In production, Vigil runs in Linux containers, where SIGTERM is what Docker and Kubernetes send.
</details>

### 13C. Graceful shutdown

<details><summary>🟢 13.15 What is graceful shutdown?</summary>

Stopping in a polite order: stop accepting new work, finish the work already in progress, release resources, then exit. The opposite is a hard stop, where in-progress requests are cut off and clients see errors.
</details>

<details><summary>🟢 13.16 What's the difference between `srv.Shutdown(ctx)` and `srv.Close()`?</summary>

Both stop accepting new connections. `Shutdown` **waits** for in-flight requests to finish (until `ctx` expires) and closes idle connections. `Close` cuts every connection off immediately. Use `Shutdown` normally and `Close` only as a last resort.
</details>

<details><summary>🟢 13.17 Why does graceful shutdown matter in production?</summary>

Every deploy stops old instances. Kubernetes sends SIGTERM to each pod during a rolling update. Without graceful shutdown, every deploy drops whatever requests were in progress, and cameras see errors several times a day.
</details>

<details><summary>🟡 13.18 Walk through `serve` from start to finish.</summary>

1. Start `srv.Serve(ln)` in a goroutine; it sends its result to `errCh` when it returns.
2. `select` waits for whichever comes first:
   - `errCh`: Serve stopped by itself (a real failure) → return the error (`ErrServerClosed` → `nil`).
   - `ctx.Done()`: a shutdown signal → continue.
3. Log "shutdown started", note the time.
4. Create a **new** context with a 10s timeout and call `srv.Shutdown`. It stops accepting and waits for in-flight requests.
5. Receive from `errCh` to confirm the Serve goroutine has finished.
6. Log "shutdown complete" with the duration, return `nil`.
</details>

<details><summary>🟡 13.19 Why can't you pass the signal context to `srv.Shutdown`?</summary>

It's already canceled; that's what triggered the shutdown. `Shutdown` would see a canceled context and give up immediately, cutting off the requests it was supposed to wait for. Cleanup needs a fresh context with its own deadline.
</details>

<details><summary>🟡 13.20 Why is `errCh` buffered with size 1? What would leak otherwise?</summary>

If `Shutdown` fails (e.g. the 10s timeout runs out), `serve` returns early **without** reading `errCh`. Later `Serve` returns and the goroutine tries to send. With an unbuffered channel and no receiver, it blocks forever: a **goroutine leak**. With a buffer of 1, the send succeeds and the goroutine exits.
</details>

<details><summary>🟡 13.21 What is a goroutine leak, and why is it dangerous?</summary>

A goroutine that never finishes because it waits on something that will never happen. Each one keeps its memory and everything it references. In a long-running server, leaks add up until memory runs out, slowly and with no error message. For every `go` statement, ask "how does this goroutine end?"
</details>

<details><summary>🟡 13.22 Why is `http.ErrServerClosed` treated as success?</summary>

After `Shutdown` or `Close`, `Serve` **always** returns `http.ErrServerClosed`. It means "stopped because you asked", not a failure. Treating it as an error would log a failure and exit with code 1 on every normal stop.
</details>

<details><summary>🟡 13.23 After `Shutdown` returns, why does `serve` still read from `errCh`?</summary>

To confirm the `Serve` goroutine has actually finished before `serve` returns. Then no goroutine is left running behind the caller's back, and any unexpected error from `Serve` is still reported.
</details>

<details><summary>🟡 13.24 Why did `run()` switch from `ListenAndServe` to `net.Listen` + `srv.Serve(ln)`?</summary>

Two reasons. A failure to bind the port (e.g. "address already in use") now shows up as a clear `listen:` error before serving starts. And `serve` takes a `net.Listener`, so the test can pass a listener on a random port. The listener also reports the real address (`ln.Addr()`), which is what gets logged.
</details>

<details><summary>🟡 13.25 What happens if a request takes longer than `shutdownTimeout`?</summary>

`Shutdown` returns `context.DeadlineExceeded`, and `serve` returns `shutdown: context deadline exceeded`. The process exits with code 1, and that request is cut off when the process ends. The timeout trades "wait for everyone" against "never hang forever".
</details>

### 13D. Testing concurrent code

<details><summary>🟢 13.26 What does `127.0.0.1:0` mean in the test?</summary>

Listen on this machine only, on **port 0**, which tells the operating system to pick any free port. The test never fails with "address already in use", even while your real Vigil runs on 8080 or tests run in parallel. `ln.Addr()` tells you which port was chosen.
</details>

<details><summary>🟡 13.27 Walk through `TestServeGracefulShutdown`.</summary>

1. Listen on a random port.
2. Build a server whose handler closes `started`, sleeps 500ms, then responds 200.
3. Run `serve` in a goroutine.
4. Send a GET in another goroutine; its result goes to `respCh`.
5. Wait for `started`, so the request is **definitely in progress**, then `cancel()` (the "Ctrl+C").
6. Check the request still finished with 200.
7. Check `serve` returned `nil`.
</details>

<details><summary>🟡 13.28 Why does the test wait for `started` before canceling?</summary>

Without it, `cancel()` could run before the request even reached the server. Shutdown would then refuse the request or finish instantly, and the test wouldn't prove "in-flight requests are completed". Waiting for the handler to start makes the test check exactly the behavior it claims to.
</details>

<details><summary>🟡 13.29 Why does every wait in the test use `select` with `time.After(5 * time.Second)`?</summary>

So a bug makes the test **fail with a clear message** instead of hanging forever. Without a timeout, a broken shutdown would block the test until `go test`'s global 10-minute timeout, with an unhelpful dump.
</details>

<details><summary>🟡 13.30 Why does the test send the request from a goroutine?</summary>

`http.Get` blocks until the response arrives (500ms+). The test must call `cancel()` **during** that time, so the request has to run concurrently. Its result comes back through the buffered `respCh`.
</details>

<details><summary>🔴 13.31 Why is a `time.Sleep` in the handler acceptable here, when sleeps in tests are usually a smell?</summary>

The sleep isn't used to *wait for* something (that's the bad kind, which makes tests slow and flaky). It *simulates* a slow request, so the request is still running when shutdown starts. The synchronization itself uses the `started` channel, not timing.
</details>

<details><summary>🔴 13.32 What would happen if the test handler were called twice?</summary>

`close(started)` on an already-closed channel **panics**. It's safe here because the test sends exactly one request. If you reuse this pattern with many requests, guard it with `sync.Once`.
</details>

<details><summary>🔴 13.33 How do you know the test isn't flaky?</summary>

Run it many times with the race detector: `go test -race -count=20 ./cmd/vigil`. A flaky test passes sometimes and fails sometimes, so one passing run proves little. Synchronizing with channels instead of sleeps is what makes it stable.
</details>

### 13E. Advanced shutdown engineering

<details><summary>🔴 13.34 Kubernetes sends SIGTERM, waits, then sends SIGKILL. How do Vigil's settings relate?</summary>

Kubernetes waits `terminationGracePeriodSeconds` (default 30s) between SIGTERM and SIGKILL. Vigil's `shutdownTimeout` (10s) must be **shorter**, so Vigil finishes on its own terms before being killed. Your README's Stage 6 plan says exactly this.
</details>

<details><summary>🔴 13.35 Why will readiness need to flip to "not ready" before shutdown starts (Step 1.12)?</summary>

Load balancers take a moment to notice an instance is stopping. If Vigil stops accepting immediately, requests already routed to it fail. Marking `/readyz` as 503 first, then shutting down, lets traffic drain away cleanly. Real systems often add a short delay between the two.
</details>

<details><summary>🔴 13.36 With a second Ctrl+C during a slow shutdown, what happens in your code? What do many servers do instead?</summary>

In your code, `stop()` runs only when `run()` returns, so the second Ctrl+C is still caught by the context and ignored: you must wait up to 10s. Many servers call `stop()` as soon as shutdown begins, which restores Go's default behavior, so a second Ctrl+C kills the process immediately. That gives operators an escape hatch.
</details>

<details><summary>🔴 13.37 If `Shutdown` times out, connections are still open. What could `serve` do about it?</summary>

Call `srv.Close()` to cut the remaining connections, then return the error. Right now it returns immediately and the process exit closes them anyway, so the result is similar. Calling `Close()` makes the forced stop explicit, and it matters if the program kept running after `serve` returned.
</details>

<details><summary>🔴 13.38 What is the shutdown order going to be once the queue and database exist?</summary>

Readiness → 503, then HTTP `Shutdown` (no new requests), then the worker pool drains the queue, then the batch writer flushes, then the MongoDB connection closes. Each step stops a **producer** before its **consumer**. In the reverse order, work arrives with nowhere to go and is lost.
</details>

<details><summary>🔴 13.39 What can graceful shutdown never protect against?</summary>

`kill -9` (SIGKILL), power loss, out-of-memory kills, and kernel panics. The process gets no chance to run code. That's why the README says events in unflushed batches can be lost on a hard crash, and why the Kafka stage exists for durability.
</details>

---

## 14. The worker pool and backpressure

This is the heart of Vigil and the code interviewers are most likely to dig into. Know this section best.

### 14A. Basics

<details><summary>🟢 14.1 What does the `ingest` package do, in one sentence?</summary>

It holds a bounded queue of jobs (heartbeats and events) and runs a fixed number of worker goroutines that take jobs from the queue and process them. Adding a job never waits: if the queue is full, it's rejected.
</details>

<details><summary>🟢 14.2 What is a worker pool?</summary>

A fixed group of goroutines (workers) that all take tasks from the same queue. Instead of starting a new goroutine for every task, you reuse a known number, so the amount of work running at once is capped.
</details>

<details><summary>🟢 14.3 What is a queue? Why is Vigil's called "bounded"?</summary>

A queue holds items waiting to be handled, first in, first out. Vigil's has a fixed maximum size (`VIGIL_QUEUE_SIZE`, default 10,000). When it's full, new jobs are refused instead of the queue growing forever.
</details>

<details><summary>🟢 14.4 How is the queue implemented?</summary>

As a buffered channel: `make(chan Job, queueSize)`. The channel's buffer **is** the queue, and its capacity is the bound. Go channels are already safe for many goroutines at once, so no extra locking is needed.
</details>

<details><summary>🟢 14.5 What's inside a `Job`?</summary>

A pointer to a `Heartbeat` **or** a pointer to an `Event` (the other is `nil`), plus `ReceivedAt`, the server time when the request arrived.
</details>

<details><summary>🟢 14.6 What does `TrySubmit` return, and what will the HTTP handler do with it?</summary>

`true` if the job was queued, `false` if the queue was full. From Step 1.11, the handler responds `202` for `true` and `429 Too Many Requests` for `false`.
</details>

<details><summary>🟢 14.7 What is backpressure?</summary>

Pushing back on senders when you're overloaded, instead of accepting work you can't handle. In Vigil, a full queue makes `TrySubmit` return `false`, which becomes a `429`, telling cameras to slow down and retry.
</details>

<details><summary>🟢 14.8 What do `len(ch)` and `cap(ch)` return for a channel?</summary>

`len` is how many items are waiting in the buffer right now. `cap` is the buffer's size. `Pool.Len()` and `Pool.Cap()` just return these.
</details>

### 14B. How it works

<details><summary>🟡 14.9 Explain `TrySubmit` line by line.</summary>

```go
select {
case p.jobs <- j:  // room in the queue: send succeeds
    return true
default:           // queue full: runs instantly instead of waiting
    return false
}
```
A `select` with a `default` case never blocks. If no other case can proceed right now, `default` runs.
</details>

<details><summary>🟡 14.10 What would happen without the `default` case?</summary>

`p.jobs <- j` would **wait** until a worker freed up space. Every HTTP handler would block on a full queue, and under load thousands of goroutines would pile up, each holding memory and a connection. Memory grows, latency explodes, and eventually the process crashes. That's the outage backpressure exists to prevent.
</details>

<details><summary>🟡 14.11 Explain the worker loop.</summary>

```go
for {
    select {
    case <-ctx.Done():
        return
    case j := <-p.jobs:
        p.proc.Process(ctx, j)
    }
}
```
Forever: wait for either cancellation (then return, ending the goroutine) or a job (then process it). Each worker handles one job at a time.
</details>

<details><summary>🟡 14.12 What's the difference between `VIGIL_WORKERS` and `VIGIL_QUEUE_SIZE`?</summary>

Workers = how many jobs are **processed at the same time**. Queue size = how many jobs can **wait**. More workers increase throughput (until the CPU or the database is the limit). A bigger queue absorbs short bursts but adds waiting time. They solve different problems, so they're separate settings.
</details>

<details><summary>🟡 14.13 With 2 workers and a queue size of 3, and a processor that blocks, how many jobs are accepted before `TrySubmit` returns false?</summary>

**5.** Each blocked worker holds one job outside the queue (2), and the queue holds 3 more. Total = workers + queueSize. Your `TestTrySubmitFullQueue` checks exactly this with 1 + 2 = 3.
</details>

<details><summary>🟡 14.14 Why is `Processor` an interface?</summary>

It separates **moving** jobs (the pool) from **doing** them (logging now, the registry and MongoDB later). The pool never changes when the work changes, and tests plug in a fake. Small interfaces like this are idiomatic Go: define the interface where it's **used**, with only the methods you need.
</details>

<details><summary>🟡 14.15 Why does `Process` return nothing instead of an error?</summary>

The worker has nobody to return an error to: the HTTP request already got its `202`. So the processor must handle its own errors (log them, retry, buffer). Returning an error the worker can only ignore would hide that responsibility.
</details>

<details><summary>🟡 14.16 Why does `NewPool` panic instead of returning an error?</summary>

Zero workers or a zero queue can only come from a programming mistake, because `config.Load` already rejects those values. A panic makes that bug impossible to miss at startup. Rule of thumb: bad **user input** → return an error. A broken **programmer assumption** → panic.
</details>

<details><summary>🟡 14.17 What does `for range p.workers` mean?</summary>

Range over an integer, added in Go 1.22: repeat the loop `p.workers` times. It's shorter than `for i := 0; i < p.workers; i++` when you don't need `i`.
</details>

<details><summary>🟡 14.18 Why is `ReceivedAt` set by the handler, not by the worker?</summary>

A job might wait in the queue for a while. If the worker stamped the time, a camera's "last seen" would be late by however long the job waited, and under load cameras could wrongly look offline. The handler stamps the moment the request actually arrived.
</details>

<details><summary>🟡 14.19 Why are `Heartbeat` and `Event` pointers in `Job`?</summary>

So "not set" is simply `nil`, and the processor can check `if j.Event != nil`. With plain struct values, you'd need a separate field to say which one is filled in.
</details>

<details><summary>🟡 14.20 Why is it safe for many goroutines to call `TrySubmit` and read from `p.jobs` at once?</summary>

Channels are safe for concurrent use by design: the Go runtime handles the locking inside. That's one reason a channel is a good queue here; with a slice you'd need a mutex.
</details>

### 14C. The tests

<details><summary>🟡 14.21 What is `processorFunc` and why does it exist?</summary>

A function type with a `Process` method that calls the function itself. Any function with the right signature becomes a `Processor`, so each test writes its fake inline. It's the same pattern as `http.HandlerFunc` in the standard library.
</details>

<details><summary>🟡 14.22 In `TestPoolProcessesAllJobs`, why count processed jobs with a channel instead of an `int`?</summary>

Four workers incrementing a plain `int` at the same time is a **data race**: updates can be lost, and `-race` reports it. Sending to a channel is safe, and receiving 100 times both counts the jobs and waits for them. (`atomic.Int64` would also work.)
</details>

<details><summary>🟡 14.23 How does `TestTrySubmitFullQueue` fill the queue exactly?</summary>

Its processor blocks until the test closes `release`. The test submits one job and waits for `started`, so the only worker is busy holding it. Then exactly 2 more fit in the queue, and the next `TrySubmit` must return `false`.
</details>

<details><summary>🟡 14.24 Why must that test wait for `started` before filling the queue?</summary>

Otherwise the worker might not have taken the first job yet. It would still be sitting in the queue, the count would be off by one, and the test would fail sometimes: a **flaky** test. Waiting on a channel makes the timing certain.
</details>

<details><summary>🟡 14.25 Why does `TestLenCap` never call `Start`?</summary>

With no workers, nothing leaves the queue, so `Len()` equals exactly the number of jobs submitted. Leaving out the moving parts makes the test simple and fully predictable.
</details>

<details><summary>🟡 14.26 How does `TestNewPoolPanics` check that a panic happened?</summary>

A deferred function calls `recover()`. If `NewPool` panicked, `recover()` returns the panic value (non-`nil`) and the test passes. If it didn't panic, `recover()` returns `nil` and the test reports an error.
</details>

<details><summary>🟡 14.27 In what order do `defer close(release)` and `defer cancel()` run?</summary>

Defers run last-in, first-out, so `close(release)` (deferred second) runs first, then `cancel()`. Closing `release` unblocks the busy worker; canceling stops all workers.
</details>

### 14D. Advanced

<details><summary>🔴 14.28 When `ctx` is canceled right now, what happens to jobs still in the queue?</summary>

They're **abandoned**: workers return and the jobs are never processed. For heartbeats that's harmless; for events it's data loss. Step 1.9 adds `Shutdown`, which drains the queue before stopping.
</details>

<details><summary>🔴 14.29 If a job and a cancel are both ready at the same moment, which does `select` choose?</summary>

One at random. Go's `select` picks uniformly among ready cases, so no case can starve the others. A worker might therefore process a job **after** cancellation. Code must not assume cancel always wins.
</details>

<details><summary>🔴 14.30 What happens today if `Process` panics?</summary>

The panic isn't recovered, so it crashes the **whole program**, not just that worker. One malformed job could take Vigil down. Step 1.10 wraps each `Process` call in `recover`.
</details>

<details><summary>🔴 14.31 `Len()` returned 9,000. Can you rely on that number?</summary>

Only as a snapshot: by the time you use it, workers and handlers may have changed it. That's fine for readiness checks and metrics, which tolerate slight staleness. Never use it for correctness, like "if `Len() < Cap()` then send", because another goroutine can fill the gap in between. That's what `TrySubmit`'s single `select` avoids.
</details>

<details><summary>🔴 14.32 What is a "check-then-act" race? How does `TrySubmit` avoid it?</summary>

Checking a condition and then acting on it in two separate steps, while another goroutine changes the state in between. "If the queue isn't full, send" can block if someone filled it in the gap. `TrySubmit` checks and sends in **one** atomic `select`, so there's no gap.
</details>

<details><summary>🔴 14.33 How would you choose the number of workers?</summary>

By measuring, not guessing. If processing is CPU-bound, around the number of CPU cores. If it mostly waits on I/O (like the database), more workers help, up to the point where the database becomes the limit. Stage 4 benchmarks different values and records the results.
</details>

<details><summary>🔴 14.34 Why not just start one goroutine per request, since goroutines are cheap?</summary>

Goroutines are cheap, but the work they do isn't. Unlimited goroutines means unlimited concurrent database writes and unlimited memory under a traffic spike. The pool caps concurrency, so overload turns into fast 429s instead of a slow collapse.
</details>

<details><summary>🔴 14.35 A huge queue (e.g. 10 million) "to be safe": good or bad?</summary>

Bad. It delays backpressure until a lot of memory is used, and a job at the back waits a long time, so "accepted" stops meaning "processed soon". A queue should absorb short bursts, not hide sustained overload. Size it from measured burst length and acceptable delay.
</details>

<details><summary>🔴 14.36 The comment says "exactly one of Heartbeat or Event is set". How could you enforce it?</summary>

Options: unexported fields with constructors like `NewHeartbeatJob(hb, at)` and `NewEventJob(ev, at)`; or a `Kind` field plus one payload. Today it's only a documented promise, and the tests even submit `Job{}`. Enforcing it costs extra code, so the simpler version is reasonable while only the handlers create jobs.
</details>

<details><summary>🔴 14.37 How is this pool similar to Kafka's design, and how is it different?</summary>

Similar: producers (handlers) put messages in a buffer, and consumers (workers) take them out independently. Different: this queue is **in memory**, so it's lost on a crash, and there's no ordering per camera or replay. Kafka stores messages durably on disk, partitions them by key, and lets consumers re-read. That's why the README's Stage 5 adds Kafka for events.
</details>

### 14E. Shutdown and draining (Step 1.9)

<details><summary>🟢 14.38 What does `Pool.Shutdown` do, in order?</summary>

1. Marks the pool closed and closes the jobs channel (under the write lock), so no new jobs are accepted.
2. Waits for all workers to finish the jobs already queued.
3. Returns `nil` when they're done, or `ctx.Err()` if the deadline passes first.
</details>

<details><summary>🟢 14.39 What does "draining" a queue mean?</summary>

Processing everything already in the queue before stopping, instead of throwing it away. Vigil's queued events would otherwise be lost on every deploy.
</details>

<details><summary>🟢 14.40 What happens when you send on a closed channel? And close a closed channel?</summary>

Both **panic**. An unrecovered panic crashes the whole program. That's why `TrySubmit` checks `closed` before sending, and `Shutdown` checks `closed` before closing.
</details>

<details><summary>🟢 14.41 What happens when you receive from a closed channel that still has items in its buffer?</summary>

You get the remaining items one by one, with `ok == true`. Only after the buffer is empty do you get the zero value with `ok == false`. That's why closing the channel means "finish what's left, then stop".
</details>

<details><summary>🟢 14.42 What is a `sync.WaitGroup`?</summary>

A counter for "how many goroutines are still running". `Add(n)` raises it, `Done()` lowers it by one, and `Wait()` blocks until it reaches zero. `Shutdown` uses it to wait for every worker.
</details>

<details><summary>🟢 14.43 What is a mutex? What's the difference between `sync.Mutex` and `sync.RWMutex`?</summary>

A mutex (mutual exclusion lock) lets only one goroutine at a time run the code it protects. A `RWMutex` has two modes: **many readers at once** (`RLock`) **or one writer alone** (`Lock`). A writer waits until all readers have left.
</details>

<details><summary>🟡 14.44 Draw the timeline where `TrySubmit` would panic without the lock.</summary>

```
A: TrySubmit                      B: Shutdown
checks closed → false
                                  closed = true
                                  close(p.jobs)
sends on p.jobs → PANIC
```
The check and the send are two separate steps, and `Shutdown` slipped in between.
</details>

<details><summary>🟡 14.45 Why isn't an atomic `closed` flag enough to prevent that panic?</summary>

An atomic flag makes **each read and write** safe, but not the **gap** between reading the flag and sending. `Shutdown` can still set the flag and close the channel right after `TrySubmit` read `false`. You need the check and the send to happen as one unit, which is what holding a lock across both gives you.
</details>

<details><summary>🟡 14.46 Why does `TrySubmit` take a **read** lock and `Shutdown` a **write** lock?</summary>

Many `TrySubmit` calls happen at once, and they don't conflict with each other, so they share read locks without slowing each other down. `Shutdown` must be alone: its write lock waits until every in-progress `TrySubmit` has released its read lock, so it can never close the channel during a send.
</details>

<details><summary>🟡 14.47 Holding a lock while sending on a channel is usually risky. Why is it fine in `TrySubmit`?</summary>

The danger is blocking while holding a lock, which makes everyone else wait too, or deadlocks. `TrySubmit`'s `select` has a `default`, so the send **never blocks**. The read lock is held for microseconds, and `Shutdown` never waits long for it.
</details>

<details><summary>🟡 14.48 How does `Shutdown` stay safe when called twice?</summary>

It closes the channel only `if !p.closed`, under the lock. The second call sees `closed == true` and skips the close, which would otherwise panic. Then it simply waits for the workers again (or returns at once if they're already done).
</details>

<details><summary>🟡 14.49 Why is `p.wg.Add(p.workers)` called before starting the goroutines, not inside each one?</summary>

If each goroutine called `Add(1)` itself, `Shutdown`'s `Wait()` could run before some goroutines had started. It would see a counter of zero and return immediately, while workers were about to run. Adding first makes the count correct before anyone can wait on it.
</details>

<details><summary>🟡 14.50 `WaitGroup` has no timeout. How does `Shutdown` give up after a deadline?</summary>

It runs `wg.Wait()` in a helper goroutine that closes a `done` channel when the workers finish. Then it `select`s on `done` vs. `ctx.Done()`, and whichever happens first wins. This "wait in a goroutine, select with a deadline" pattern turns any blocking call into one with a timeout.
</details>

<details><summary>🟡 14.51 What's the difference between canceling `Start`'s context and calling `Shutdown`?</summary>

| | Cancel `Start`'s ctx | `Shutdown(ctx)` |
|---|---|---|
| Queued jobs | abandoned | processed |
| Use for | emergencies, tests | normal stop |
</details>

<details><summary>🟡 14.52 Why does `Shutdown` unlock before waiting for the workers?</summary>

The lock only needs to protect setting `closed` and closing the channel. Holding it while waiting would block every `TrySubmit` call for the whole drain, and those should return `false` instantly. Hold locks for as short a time as possible.
</details>

<details><summary>🟡 14.53 Why can't a `Pool` be copied? How does the code prevent it?</summary>

It contains a `WaitGroup` and a `RWMutex`. A copy would have its own separate counter and lock, so the two copies would stop coordinating. `NewPool` returns `*Pool` and all methods use pointer receivers, so callers only ever pass the pointer around. `go vet`'s copylocks check catches accidental copies.
</details>

<details><summary>🟡 14.54 How does `TestTrySubmitDuringShutdown` make 50 goroutines start at the same time?</summary>

Each goroutine first waits on `<-begin`. The test closes `begin` once, and a closed channel releases **all** waiters at once, like a starting gun. Then they hit `TrySubmit` while `Shutdown` runs.
</details>

<details><summary>🟡 14.55 That test checks `accepted == processed`. Why is that a stronger check than "no panic"?</summary>

"No panic" only shows the code doesn't crash. `accepted == processed` shows every job that `TrySubmit` reported as accepted was actually processed. None were lost between being accepted and `Shutdown` returning. It tests the **promise** callers rely on.
</details>

<details><summary>🟡 14.56 Why does `TestShutdownDrainsQueue` fill the queue before calling `Start`?</summary>

So all 50 jobs are guaranteed to be waiting when `Shutdown` begins. If workers were already running, many jobs might finish before `Shutdown`, and the test wouldn't prove that draining works.
</details>

<details><summary>🔴 14.57 If `Shutdown` times out, is the helper goroutine leaked?</summary>

Not forever. It's still blocked in `wg.Wait()`, and it exits as soon as the slow worker finishes. If a job never finished, it would leak, along with the stuck worker. In practice the process exits soon after a shutdown timeout, which ends everything.
</details>

<details><summary>🔴 14.58 What happens if `Shutdown` is called before `Start`?</summary>

No workers were added, so `wg` is zero and `Shutdown` returns `nil` at once. Any jobs already in the queue are never processed. It's not a problem today, because `main` will always call `Start` first, but it's a good edge case to mention.
</details>

<details><summary>🔴 14.59 What is a deadlock? Could this pool deadlock?</summary>

A deadlock is when goroutines wait on each other forever. The classic cause is holding a lock while blocking on something that needs the same lock. This pool avoids it: `TrySubmit` never blocks while holding the read lock (thanks to `default`), and `Shutdown` releases the write lock before waiting for workers.
</details>

<details><summary>🔴 14.60 How does the Go race detector work, and why run the race test with `-count=20`?</summary>

It instruments every memory access and reports when two goroutines touch the same memory without synchronization, with at least one writing. But it only sees races that **actually happen** in that run, and races depend on timing. Running 20 times gives many different interleavings a chance to show up.
</details>

<details><summary>🔴 14.61 "Only the sender should close a channel." Who closes `p.jobs`, and how is that rule kept?</summary>

`Shutdown` closes it, while `TrySubmit` is the sender. That bends the rule. The lock makes it safe: `Shutdown` can only close when no `TrySubmit` is in the middle of sending, and after that every `TrySubmit` sees `closed` and doesn't send. When closing happens outside the sender, you need exactly this kind of coordination.
</details>

<details><summary>🔴 14.62 Where does `Pool.Shutdown` fit in Vigil's overall shutdown order?</summary>

Readiness → 503, then HTTP `Shutdown` (no new requests, so no new `TrySubmit`), then `Pool.Shutdown` (drain queued jobs), then the batch writer flushes, then MongoDB disconnects. Each step stops a producer before its consumer.
</details>

### 14F. Panic recovery (Step 1.10)

<details><summary>🟢 14.63 What is a panic in Go? Give three things that cause one.</summary>

A panic is Go's "something is badly wrong, stop now" signal. It unwinds the goroutine's stack, running deferred functions along the way. Causes: using a `nil` pointer, indexing past the end of a slice, sending on a closed channel, or calling `panic(...)` explicitly.
</details>

<details><summary>🟢 14.64 If a worker goroutine panics and nothing recovers it, what happens?</summary>

The **whole program** crashes: every goroutine, including the HTTP server and the other workers. One bad job would disconnect every camera. A panic doesn't stay inside the goroutine where it happened.
</details>

<details><summary>🟢 14.65 What does `recover()` do?</summary>

Called inside a deferred function, it stops an ongoing panic and returns the panic's value. The function then returns normally instead of crashing. If there's no panic, `recover()` returns `nil`.
</details>

<details><summary>🟢 14.66 What does `Pool.Panics()` return, and why does it exist?</summary>

How many jobs have panicked since the pool was created. Recovering silently would hide real bugs. The counter makes them visible, and later it becomes a metric that should alert someone when it's above zero.
</details>

<details><summary>🟡 14.67 Why must `recover()` be called inside a deferred function?</summary>

During a panic, normal code stops running; only deferred functions run as the stack unwinds. A `recover()` anywhere else is either never reached or runs when there's no panic, and returns `nil`.
</details>

<details><summary>🟡 14.68 Can a `recover` in `main` catch a panic in a worker goroutine?</summary>

No. `recover` only works in the **same goroutine** that panicked. Each goroutine must protect itself, which is why the recovery is inside the worker, around each `Process` call.
</details>

<details><summary>🟡 14.69 Why recover per job (`process`) instead of around the whole worker loop?</summary>

If the recovery wrapped the `for` loop, a panic would still end the loop, and that worker would be gone for good. After a few bad jobs, no workers would be left and the queue would fill forever. Recovering around one `Process` call limits the damage to that single job.
</details>

<details><summary>🟡 14.70 Why log `debug.Stack()` and not just the panic value?</summary>

The value says *what* went wrong ("invalid memory address"). The stack trace says *where*: the exact file and line, and the chain of calls that led there. Without it, the bug is very hard to find.
</details>

<details><summary>🟡 14.71 Why is the panic counter an `atomic.Int64` instead of an `int` with a mutex?</summary>

Several workers can increment it at the same moment, so a plain `int` would be a data race. For a single number that's only added to and read, with no check-then-act, an atomic does the job without a lock and is simpler and faster.
</details>

<details><summary>🟡 14.72 What happens to the job that panicked?</summary>

It's lost: never retried, not stored. Recovery keeps Vigil running, but it doesn't fix the job. For an event, that's data loss, which is why the stack trace and counter matter: the real fix is finding the bug.
</details>

<details><summary>🟡 14.73 What do `t.Helper()` and `t.Cleanup()` do in `captureLogs`?</summary>

`t.Helper()` tells Go this is a helper, so failures are reported at the line in the test that called it. `t.Cleanup(f)` runs `f` when the test finishes, even if it failed. Here it restores the original logger.
</details>

<details><summary>🟡 14.74 Why does `TestProcessPanicKeepsWorkerAlive` use exactly one worker?</summary>

With one worker, jobs run in order, so the expected result `cam-0,cam-1,cam-3,cam-4` is predictable. It also makes the plain `processed` slice safe: only that one worker appends to it, and the test reads it only after `Shutdown` has waited for the worker to finish.
</details>

<details><summary>🟡 14.75 How does the test prove the stack trace was logged?</summary>

It checks the captured log contains `goroutine`. Every Go stack trace starts with a line like `goroutine 7 [running]:`, so that word only appears if the stack was included.
</details>

<details><summary>🔴 14.76 Can `recover` catch every crash in Go?</summary>

No. Some failures are **fatal errors**, not panics, and kill the program regardless. Examples: `concurrent map writes` (two goroutines writing a map at once), running out of memory, and a deadlock where every goroutine is asleep. That's one reason race-free code matters: `recover` won't save you from a map race.
</details>

<details><summary>🔴 14.77 Is it always safe to continue after recovering from a panic?</summary>

Not always. If the panic happened halfway through updating shared state (e.g. while holding a mutex that's never unlocked, or after half-updating a struct), continuing may use corrupted state. It's reasonably safe here because each job is independent. For shared state like the future registry, `defer mu.Unlock()` makes sure locks are released even during a panic.
</details>

<details><summary>🔴 14.78 Doesn't Go's HTTP server already recover panics? Why does the pool need its own?</summary>

`net/http` recovers panics inside **handlers**, logs them, and closes that connection, so one bad request doesn't crash the server. But workers run in goroutines the pool started itself, outside any handler. `net/http` can't protect them, so the pool must.
</details>

<details><summary>🔴 14.79 "Panics should crash the program so bugs get noticed." How do you answer that?</summary>

It's a real tradeoff. Crashing is the safest choice when state may be corrupted. For an ingest service where jobs are independent, losing one job is far better than dropping every camera's connection. Recovery here comes with logging the stack, counting, and (later) alerting, so bugs are still noticed, just without an outage.
</details>

<details><summary>🔴 14.80 Why does `captureLogs` mean those tests must not use `t.Parallel()`?</summary>

It replaces the **global** default logger. Two parallel tests would replace it at the same time, mix up each other's output, and restore the wrong logger. Same issue as `t.Setenv`: global state and parallel tests don't mix.
</details>

---

## 15. Wiring it together: 429, Submitter, shutdown order

Step 1.11 connected the HTTP layer to the worker pool. Vigil now has real end-to-end backpressure.

> In Step 1.12, `Submitter` was renamed to `Queue` and gained `Len()` and `Cap()`, and `fakeSubmitter` became `fakeQueue`. The answers below still apply under the new names.

### 15A. The request path

<details><summary>🟢 15.1 What happens now when a camera sends a valid heartbeat?</summary>

1. The handler decodes and validates it.
2. It builds an `ingest.Job` with the heartbeat and `ReceivedAt = now`.
3. `enqueue` calls `TrySubmit`. If the queue accepted it → `202`. If not → `429`.
4. Later, a worker takes the job and calls `logProcessor.Process`, which logs it.

The HTTP response is sent **before** the job is processed.
</details>

<details><summary>🟢 15.2 What does 429 Too Many Requests mean? Is it the client's fault?</summary>

"I'm too busy right now, try again later." Unlike most 4xx codes, the request itself is fine; the server is overloaded. Retrying the same request later is exactly the right thing to do.
</details>

<details><summary>🟢 15.3 What does the `Retry-After: 1` header tell the camera?</summary>

Wait at least 1 second before retrying. Good clients respect it, so retries are spread out instead of every camera hammering the server again instantly.
</details>

<details><summary>🟢 15.4 Why is the response 202 and not 200 now?</summary>

202 Accepted means "queued, will be processed later". The job is only in the queue when the response goes out. A worker processes it afterwards, so the server can't truthfully say "done".
</details>

<details><summary>🟢 15.5 Where do the "heartbeat" log lines come from now?</summary>

From `logProcessor.Process`, which runs in **worker goroutines**, not in the handler. Seeing them proves the request went all the way through the queue.
</details>

<details><summary>🟡 15.6 What does `enqueue` do, and why is it a separate method?</summary>

It calls `TrySubmit` and responds 202 or 429 (with `Retry-After`). Both handlers end with the same "submit and respond" logic, so it lives in one place. A change, like a different `Retry-After` value, happens once.
</details>

<details><summary>🟡 15.7 In `enqueue`, why is `Retry-After` set before `writeError`?</summary>

`writeError` calls `WriteHeader`, which sends the headers. Headers set after that are silently ignored, so the camera would never see `Retry-After`.
</details>

<details><summary>🟡 15.8 Why does each handler read the clock once (`now := h.now()`) and use it twice?</summary>

Validation and `ReceivedAt` then use the exact **same** instant. Calling `h.now()` twice would give two slightly different times, and a timestamp could pass validation at one instant but be compared against another.
</details>

<details><summary>🟡 15.9 Why validate before calling `TrySubmit`?</summary>

Invalid requests would otherwise take up queue space and worker time, only to be rejected later. Rejecting them at the door keeps the queue for real work. The tests prove invalid requests reach the submitter zero times.
</details>

<details><summary>🟡 15.10 The job stores `&hb`, a pointer to a local variable. Isn't that dangerous once the handler returns?</summary>

No, not in Go. The compiler's **escape analysis** sees the pointer outlives the function and allocates `hb` on the heap instead of the stack. The garbage collector frees it once nothing references it. (In C this would be a real bug.)
</details>

<details><summary>🟡 15.11 Why were the "heartbeat received" logs removed from the handlers?</summary>

The processor now logs each job. Logging in both places would double log volume for nothing: at 10,000 cameras with 5-second heartbeats, that's 2,000 extra lines per second. Log once, where the work happens.
</details>

### 15B. The `Submitter` interface

<details><summary>🟢 15.12 What is `api.Submitter`?</summary>

An interface with one method, `TrySubmit(ingest.Job) bool`. The handler depends on it instead of on the concrete `*ingest.Pool`.
</details>

<details><summary>🟡 15.13 Why is `Submitter` defined in `api` and not in `ingest`?</summary>

Go convention: **the consumer defines the interface**, with only the methods it needs. `api` needs only `TrySubmit`, so its interface has only that. `ingest` doesn't need to know `api` exists.
</details>

<details><summary>🟡 15.14 How does `*ingest.Pool` "implement" `api.Submitter` with no `implements` keyword?</summary>

Go interfaces are satisfied **implicitly**: any type with the right methods qualifies. `*ingest.Pool` has `TrySubmit(ingest.Job) bool`, so `api.NewHandler(pool)` compiles. Neither package mentions the other's type in a declaration.
</details>

<details><summary>🟡 15.15 How does `fakeSubmitter` help the tests?</summary>

It records every job it receives and can be told to reject. Tests can check exactly **what** reached the queue (the right type, camera ID, `ReceivedAt`) and trigger the 429 path, without starting a real pool, goroutines or timing.
</details>

<details><summary>🟡 15.16 `fakeSubmitter` appends to a slice with no lock. Why is that safe?</summary>

`ServeHTTP` runs synchronously in these tests: one goroutine sends the request and checks the result. With only one goroutine touching the slice, there's no race. A fake used from many goroutines would need a lock.
</details>

<details><summary>🟡 15.17 Why is `NewHandler`'s submitter a required parameter instead of a field you set later?</summary>

A handler without a submitter would crash with a `nil` interface the first time `TrySubmit` is called. Making it a constructor parameter means you can't forget it; the code won't compile without it.
</details>

<details><summary>🔴 15.18 What would happen if `nil` were passed to `NewHandler`?</summary>

It compiles, but the first valid request would panic in `enqueue` with a nil interface method call. `net/http` would recover that panic for the request (closing the connection), but every valid request would fail. A constructor could guard against it with a check, the same way `NewPool` checks its sizes.
</details>

### 15C. Startup and shutdown in `main`

<details><summary>🟢 15.19 In what order does `run` start things now?</summary>

Signal context → config → listener → worker pool → HTTP server → `serve` (blocks until shutdown) → drain the pool → exit. Everything that can fail cheaply (config, port) happens before any goroutine starts.
</details>

<details><summary>🟢 15.20 What is the shutdown order, and why?</summary>

HTTP stops first (no new requests, so no new jobs), then the pool drains (every queued job is processed), then the program exits. The **producer** stops before the **consumer**. In reverse, requests would keep arriving after the pool closed and get rejected.
</details>

<details><summary>🟡 15.21 Why does the pool's `Start` get `context.Background()` instead of the signal context?</summary>

Canceling `Start`'s context is the pool's **hard stop**: workers quit and queued jobs are abandoned. The signal context is canceled the instant you press Ctrl+C, which would throw the queue away **before** `pool.Shutdown` could drain it. With `Background()`, only `pool.Shutdown` stops the workers, and it drains first.
</details>

<details><summary>🟡 15.22 Why is `serve`'s error saved in `serveErr` instead of returned immediately?</summary>

The queue still needs draining whether HTTP stopped cleanly or not. Returning immediately would skip the drain and lose queued jobs. The error is returned after the drain.
</details>

<details><summary>🟡 15.23 What does `errors.Join(serveErr, fmt.Errorf("drain queue: %w", err))` do when `serveErr` is `nil`?</summary>

`errors.Join` skips `nil` errors, so it returns just the drain error. If both failed, the result contains both, and `errors.Is` can find either one.
</details>

<details><summary>🟡 15.24 What is `drainTimeout`, and how does it relate to `shutdownTimeout`?</summary>

`drainTimeout` (10s) limits how long `pool.Shutdown` waits for queued jobs. `shutdownTimeout` (10s) limits how long HTTP shutdown waits for in-flight requests. They run one after another, so the worst case is about 20s, still under Kubernetes' default 30s grace period.
</details>

<details><summary>🟡 15.25 Why log `pool.Len()` when the drain starts?</summary>

It shows how much work was waiting when shutdown began. If drains often start with thousands of jobs and time out, that's a sign the timeout is too short or the workers too slow. It's also a snapshot, which is fine for a log line.
</details>

<details><summary>🟡 15.26 What is `logProcessor`, and why does it have no fields?</summary>

A temporary `ingest.Processor` that just logs each job, until the registry exists (Stage 2). It needs no state, so it's an empty struct: `struct{}` uses no memory. `logProcessor{}` creates one.
</details>

<details><summary>🟡 15.27 What does a `switch` with no condition mean?</summary>

`switch { case a: ... case b: ... }` checks each case top to bottom and runs the first one that's true, like `if / else if`. It's a common Go idiom when the cases test different things (`j.Heartbeat != nil`, `j.Event != nil`).
</details>

<details><summary>🔴 15.28 Between HTTP shutdown and pool shutdown, could a request still call `TrySubmit`?</summary>

No. `serve` returns only after `srv.Shutdown` has finished, which waits for every in-flight request to complete. By the time `pool.Shutdown` runs, no handler is running. Even if one were, the pool's lock makes a late `TrySubmit` return `false` safely instead of panicking.
</details>

<details><summary>🔴 15.29 What if HTTP shutdown times out? Are the queued jobs lost?</summary>

No. `serve` returns a `shutdown:` error, but `run` still drains the pool. Queued jobs are processed. Only requests still in progress past the timeout are cut off. Returning the error *after* draining is what makes this work.
</details>

<details><summary>🔴 15.30 Which piece of Vigil now turns overload into a fast 429? Trace the whole chain.</summary>

Traffic grows → workers can't keep up → the bounded channel fills → `TrySubmit`'s `select` hits `default` and returns `false` → `enqueue` responds 429 with `Retry-After: 1` → cameras wait and retry. Memory stays bounded the whole time, because nothing ever waits on a full queue.
</details>

<details><summary>🔴 15.31 Is 1 second the right `Retry-After`?</summary>

It's a reasonable start, not a measured value. If thousands of cameras all retry after exactly 1 second, they arrive together again. Better clients add **jitter** (a random extra delay) and back off exponentially when 429s continue. Your simulator in Step 1.14 will respect `Retry-After`; jitter and backoff are worth mentioning as improvements.
</details>

<details><summary>🔴 15.32 Why is `api` → `ingest` the right import direction, and what would break if `ingest` imported `api`?</summary>

`api` needs `ingest.Job` to build jobs. `ingest` is lower level: it moves jobs and knows nothing about HTTP. If `ingest` imported `api`, Go would refuse to compile (import cycle). Design-wise it would also tie the queue to HTTP, so a future Kafka consumer couldn't reuse it cleanly.
</details>

---

## 16. Readiness: `/readyz`

<details><summary>🟢 16.1 What does `/readyz` answer, and what are its three possible responses?</summary>

"Should I get traffic right now?"
- `503 {"status":"not ready","reason":"shutting down"}` after shutdown has begun
- `503 {"status":"not ready","reason":"queue nearly full"}` when the queue is at least 90% full
- `200 {"status":"ready"}` otherwise
</details>

<details><summary>🟢 16.2 What's the difference between liveness and readiness?</summary>

| | `/healthz` (liveness) | `/readyz` (readiness) |
|---|---|---|
| Question | Is the process broken? | Should I get traffic now? |
| If it fails | Kubernetes **restarts** the pod | Load balancer **stops sending traffic**; nothing restarts |
| Checks | nothing | queue fullness, shutdown state |
</details>

<details><summary>🟢 16.3 What does 503 Service Unavailable mean?</summary>

"I can't handle requests right now, but it's temporary." Health checkers and load balancers treat it as "don't route here for now".
</details>

<details><summary>🟢 16.4 Who calls `/readyz` in production?</summary>

Load balancers and Kubernetes (the readiness probe), every few seconds. When it fails, the instance is taken out of rotation until it passes again. Nobody restarts it.
</details>

<details><summary>🟢 16.5 What is `atomic.Bool`?</summary>

A boolean that many goroutines can read and write safely without a mutex. `Store(true)` sets it and `Load()` reads it. Its zero value is `false`.
</details>

<details><summary>🟡 16.6 Why must `/healthz` keep returning 200 even when the queue is full?</summary>

A full queue means "busy", not "broken". If liveness failed, Kubernetes would restart the pod. The restart throws away every queued job, and the remaining pods get even more load, which can cascade into restarting them all. `TestHealthzWhileNotReady` proves the two endpoints stay independent.
</details>

<details><summary>🟡 16.7 Why does readiness fail at 90% and not 100%?</summary>

At 100%, requests are already getting 429s. Failing a bit earlier lets the load balancer move traffic away **before** clients see errors. The 10% margin covers the time between readiness failing and the load balancer reacting.
</details>

<details><summary>🟡 16.8 With `Cap() = 200`, at what `Len()` does `/readyz` start returning 503?</summary>

At 180. The check is `Len × 100 >= Cap × 90`: 180 × 100 = 18,000 and 200 × 90 = 18,000, so 180 is the first "not ready" value. At 179 it's still ready.
</details>

<details><summary>🟡 16.9 Why `Len()*100 >= Cap()*readyMaxQueuePct` instead of `float64(Len())/float64(Cap()) >= 0.9`?</summary>

Integer math is exact: no rounding surprises, no conversions, no division. Multiplying both sides by 100 turns the percentage comparison into a whole-number one. It also can't divide by zero.
</details>

<details><summary>🟡 16.10 Why is "shutting down" an `atomic.Bool` and not a plain `bool`?</summary>

`main` sets it from one goroutine while handler goroutines read it at the same time. A plain `bool` would be a data race. A single flag with no check-then-act is exactly what atomics are for.
</details>

<details><summary>🟡 16.11 Why is there no way to undo `SetNotReady`?</summary>

It's only called when shutdown begins, and a server that's shutting down never becomes ready again. Keeping it one-way makes it simple and impossible to flip back by mistake.
</details>

<details><summary>🟡 16.12 Why was `Submitter` renamed to `Queue`?</summary>

It grew from one method (`TrySubmit`) to three (`TrySubmit`, `Len`, `Cap`). "Submitter" only described one of them. "Queue" describes what the thing is. Names should match what code actually does.
</details>

<details><summary>🟡 16.13 Did `ingest` need to change for `*ingest.Pool` to satisfy the new `Queue` interface?</summary>

No. The pool already had `Len()` and `Cap()` (added in Step 1.8). Because Go interfaces are satisfied implicitly, adding methods to the interface in `api` just worked.
</details>

<details><summary>🟡 16.14 What is `beforeShutdown`, and why is it a callback instead of `serve` calling `SetNotReady` directly?</summary>

A function passed into `serve` and called right before `srv.Shutdown`. `serve` decides **when** it runs; `run` decides **what** runs. `serve` stays independent of handlers and readiness, and the test can pass its own function to check it was called.
</details>

<details><summary>🟡 16.15 In `serve(ctx, srv, ln, h.SetNotReady)`, why is there no `()` after `SetNotReady`?</summary>

`h.SetNotReady` is a **method value**: the method bound to `h`, passed as a function. Writing `h.SetNotReady()` would call it immediately, marking the server not ready before it even starts, and pass its (non-existent) result.
</details>

<details><summary>🟡 16.16 Why does `serve` check `if beforeShutdown != nil`?</summary>

Calling a `nil` function panics. The check makes the callback optional, so callers that don't need it can pass `nil`.
</details>

<details><summary>🟡 16.17 Why does readiness flip before `srv.Shutdown`, not after?</summary>

Once `Shutdown` starts, the listener closes and new connections are refused outright. Flipping readiness first is the signal "stop routing to me" while the server can still answer. Flipping it after would be pointless, because nobody could reach `/readyz` any more.
</details>

<details><summary>🟡 16.18 How does `TestReadyz` pin down the exact threshold?</summary>

With capacity 10, it tests 8 queued (must be ready) and 9 queued (must be not ready). If someone changed `>=` to `>`, the "exactly at threshold" case would fail. Testing both sides of a boundary is how you catch off-by-one errors.
</details>

<details><summary>🟡 16.19 What does `maps.Equal(got, tt.wantBody)` check?</summary>

That both maps have exactly the same keys with the same values: nothing missing, nothing extra. `maps` is a standard library package since Go 1.21.
</details>

<details><summary>🟡 16.20 How does `main_test.go` check that `beforeShutdown` was called, without waiting?</summary>

```go
select {
case <-notReady:
default:
    t.Error("beforeShutdown was not called")
}
```
A `select` with `default` never blocks. If the callback closed `notReady`, the first case runs; otherwise `default` reports the failure. No wait is needed because `serve` has already returned, and it calls the callback before returning.
</details>

<details><summary>🔴 16.21 In Kubernetes, flipping readiness and immediately calling `Shutdown` still drops some requests. Why, and what's the fix?</summary>

Load balancers only check readiness every few seconds, and updating routing takes time too. For a moment after readiness fails, traffic is still sent to the pod, and if the listener is already closed, those requests fail. The fix is a short pause (a few seconds) between `SetNotReady` and `srv.Shutdown`, often done with a Kubernetes `preStop` hook or a configurable delay. That belongs to Stage 6.
</details>

<details><summary>🔴 16.22 Readiness is based on a `Len()` snapshot. Is that a problem?</summary>

No. Readiness is a hint checked every few seconds, so being a moment out of date is harmless. It never makes a correctness decision; `TrySubmit` still enforces the real limit. This is the right use of a snapshot (question 14.31).
</details>

<details><summary>🔴 16.23 Could readiness "flap" between ready and not ready? Why does that matter?</summary>

Yes. If the queue hovers around 90%, readiness flips back and forth with each check, and the load balancer keeps adding and removing the pod. That's called **flapping**. Fixes include two thresholds (not ready at 90%, ready again only below 70%, called **hysteresis**), or requiring several failed checks in a row. Kubernetes probes have a `failureThreshold` setting for this.
</details>

<details><summary>🔴 16.24 If every Vigil instance is 90% full, every `/readyz` fails. What happens?</summary>

The load balancer has nowhere healthy to send traffic. Depending on its settings, it either rejects everything or (commonly) ignores readiness and sends traffic to all instances anyway. Either way, cameras get 429s, which is still correct backpressure. The real fix is more capacity: more instances or faster processing. Readiness balances load; it can't create capacity.
</details>

<details><summary>🔴 16.25 Why doesn't `/readyz` check MongoDB (once it exists)?</summary>

It could, and many services do. But for Vigil, accepting requests doesn't need the database: events are queued and buffered (Stage 3 adds a fallback buffer). Failing readiness on a database blip would push all traffic away for no reason. Whether readiness should check a dependency depends on whether the service can do useful work without it.
</details>

---

## 17. The camera simulator (`camsim`)

### 17A. Basics

<details><summary>🟢 17.1 What is `camsim`, and why does Vigil need it?</summary>

A separate program that pretends to be many cameras at once, sending heartbeats (and sometimes events) to Vigil over HTTP. One curl request at a time can't show how Vigil behaves under load. `camsim` can, and Stage 4 uses it for benchmarks.
</details>

<details><summary>🟢 17.2 Why is `camsim` in `cmd/camsim` and not inside `cmd/vigil`?</summary>

It's a different program with its own `main`. Each binary gets its own folder under `cmd/`. `camsim` talks to Vigil only over HTTP, exactly like a real camera, so it tests the real API rather than internal functions.
</details>

<details><summary>🟢 17.3 How is each camera simulated?</summary>

As one goroutine. 200 cameras = 200 goroutines, each with its own ID (`cam-000001`), its own timer, and its own event counter. Goroutines are cheap enough that this simple model scales to thousands on a laptop.
</details>

<details><summary>🟢 17.4 What do the flags do?</summary>

- `-cameras`: how many cameras (goroutines)
- `-interval`: time between heartbeats per camera
- `-target`: Vigil's base URL
- `-duration`: how long to run
- `-event-rate`: chance (0 to 1) that a tick also sends an event

`run` checks each one and returns a clear error for invalid values, e.g. `-cameras 0`.
</details>

<details><summary>🟢 17.5 What does `camsim` print at the end?</summary>

How long it ran and four counters: `accepted` (202), `rejected` (429), `other` (any other status) and `net_errors` (the request failed to send or got no response).
</details>

<details><summary>🟢 17.6 What is the `flag` package?</summary>

Go's standard library for command-line options. `flag.Int("cameras", 100, "...")` defines `-cameras` with a default and a help text, and returns a pointer. `flag.Parse()` reads the actual command line. That's why the code uses `*cameras`.
</details>

### 17B. How it works

<details><summary>🟡 17.7 Why does each camera wait a random time before its first heartbeat?</summary>

If all cameras started together, they'd all send on the same instant on **every** tick: a burst, then silence. That's a **thundering herd**. A random first delay between 0 and `interval` spreads them evenly, and they stay spread because their tickers share the same period. Real cameras boot at different times, so this is also more realistic.
</details>

<details><summary>🟡 17.8 What's the difference between `time.NewTimer` and `time.NewTicker`?</summary>

A **timer** fires **once** after a delay (used for the random first delay). A **ticker** fires **repeatedly** every interval (used for heartbeats). Both should be stopped with `defer ...Stop()` to release their resources.
</details>

<details><summary>🟡 17.9 Why does the first-delay wait use `select` with `ctx.Done()`?</summary>

If the simulation ends (or Ctrl+C) during the random delay, the camera should stop right away, not wait out the delay first. The same `select` on `ctx.Done()` and a timer channel appears in the worker loop and in `serve`.
</details>

<details><summary>🟡 17.10 Why does `camsim` use one shared `http.Client` for all cameras?</summary>

An `http.Client` keeps a pool of open connections and reuses them (keep-alive). One client per request would open a new TCP connection every time, so you'd measure connection setup instead of Vigil. `http.Client` is safe for many goroutines at once.
</details>

<details><summary>🟡 17.11 What does `MaxIdleConnsPerHost: cameras` do, and what if it were left at Go's default?</summary>

It lets the client keep up to `cameras` idle connections open to Vigil, one per camera. Go's default is **2** per host. With 200 cameras, almost every request would close and reopen a connection, adding latency and CPU work on both sides.
</details>

<details><summary>🟡 17.12 Why does the client have a 5-second timeout?</summary>

`http.Client` has **no** timeout by default. If Vigil hung, every camera goroutine would wait forever. With a timeout, a stuck request fails and counts as a network error.
</details>

<details><summary>🟡 17.13 Why read the response body to the end and then close it?</summary>

Closing returns the connection. If the body isn't fully read first, Go can't reuse the connection for the next request and has to open a new one. `io.Copy(io.Discard, resp.Body)` reads and throws away the rest, then `Close()` returns the connection to the pool.
</details>

<details><summary>🟡 17.14 How is the simulation stopped?</summary>

Two contexts layered together: `signal.NotifyContext` (Ctrl+C) wrapped in `context.WithTimeout` (`-duration`). Whichever happens first cancels the context, and every camera's `select` sees `ctx.Done()` and returns.
</details>

<details><summary>🟡 17.15 How does `Run` know every camera has finished?</summary>

A `sync.WaitGroup`. `wg.Add(1)` before starting each camera goroutine, `defer wg.Done()` inside it, and `wg.Wait()` at the end of `Run` blocks until all have returned.
</details>

<details><summary>🟡 17.16 Why are the counters `atomic.Int64`?</summary>

All camera goroutines update them at the same time. Plain `int` fields would be a data race. Each counter is a single number that's only added to and read, which is exactly what atomics are for.
</details>

<details><summary>🟡 17.17 How are event IDs kept unique?</summary>

Each camera combines its own ID with a per-camera counter: `cam-000001-evt-1`, `cam-000001-evt-2`. Each counter belongs to one goroutine, so it needs no lock, and different cameras can never produce the same ID.
</details>

<details><summary>🟡 17.18 Why is the random number code safe to call from 200 goroutines?</summary>

`math/rand/v2`'s top-level functions (`rand.N`, `rand.Float64`) are safe for concurrent use. A single shared `*rand.Rand` created with `rand.New` would not be. `rand.N(interval)` works directly with a `time.Duration` because it's generic.
</details>

<details><summary>🟡 17.19 Why is the logic in `sim.go` with a `Sim` type, while `main.go` only parses flags?</summary>

So the test can call `Run` directly against a fake server, without parsing flags or running a real program. Same idea as `serve` taking a listener: shape the code so it can be tested.
</details>

### 17C. The test

<details><summary>🟡 17.20 What is `httptest.NewServer`, and how is it different from `httptest.NewRecorder`?</summary>

`NewServer` starts a **real** HTTP server on a random local port, so real network requests can reach it. `NewRecorder` is a fake response writer for calling a handler directly, with no network. `camsim` makes real HTTP requests, so it needs a real server.
</details>

<details><summary>🟡 17.21 Why does the fake server use a mutex for its maps but atomics for its counters?</summary>

The server handles requests in many goroutines at once. Maps aren't safe for concurrent writes; doing so can crash with a fatal error, which `recover` can't catch. So the maps are guarded by a mutex. The counters are single numbers, so atomics are enough.
</details>

<details><summary>🟡 17.22 Why does the fake server answer events with 429 instead of 202?</summary>

So the test checks **both** counters: heartbeats must show up as `accepted`, events as `rejected`. If every response were 202, a bug that counted 429s wrongly would go unnoticed.
</details>

<details><summary>🟡 17.23 How does the test check that `Run` stops when the context ends?</summary>

It runs `Run` in a goroutine that closes `done` when it returns, then waits up to 5 seconds. It also checks `ctx.Err() != nil` afterwards, proving `Run` didn't return *too early*, before the context ended.
</details>

<details><summary>🔴 17.24 Is calling `t.Errorf` from the fake server's goroutines allowed?</summary>

Yes. `t.Errorf` is safe to call from other goroutines, **as long as the test hasn't finished**. Here `defer srv.Close()` waits for in-flight handlers, so no handler runs after the test ends. (`t.Fatal` is different: it must only be called from the test's own goroutine.)
</details>

### 17D. Advanced

<details><summary>🔴 17.25 The requests don't use `ctx`. What happens to a request in flight when the simulation ends?</summary>

It keeps going until it finishes or hits the 5-second client timeout, so `Run` can return up to 5 seconds late if Vigil is slow. Using `http.NewRequestWithContext(ctx, ...)` would cancel in-flight requests immediately. The tradeoff: those canceled requests would count as network errors at the end of every run.
</details>

<details><summary>🔴 17.26 Each camera waits for its response before its next tick. What does that mean for load testing?</summary>

It's a **closed-loop** load generator: if Vigil slows down, cameras send less, because they're waiting. That hides how bad things really got, a problem called **coordinated omission**. An **open-loop** generator sends on schedule no matter what. Real cameras are closer to open-loop, which is worth knowing when you read the numbers in Stage 4.
</details>

<details><summary>🔴 17.27 Why can't `camsim` on the same laptop as Vigil give perfectly accurate benchmark numbers?</summary>

Both programs compete for the same CPU cores and memory. When `camsim` is busy, Vigil gets less CPU, and the numbers reflect both programs. Real benchmarks run the load generator on a separate machine, or at least write down this limitation next to the results.
</details>

<details><summary>🔴 17.28 What does a 429 count tell you, and what doesn't it tell you?</summary>

It tells you how often Vigil's queue was full. It doesn't tell you how long requests took, or whether Vigil was close to full without rejecting. That's why Step 1.14 adds latency percentiles: counts alone can hide a slow system.
</details>

<details><summary>🔴 17.29 A marshal error is counted as a network error. Is that right?</summary>

Not quite. `json.Marshal` can't fail for these simple structs, so it never happens in practice, but if it did, the count would be misleading. A separate counter, or simply treating it as impossible, would be more accurate. Small details like this are what careful reviewers notice.
</details>

### 17E. Latency statistics and `Retry-After` (Step 1.14, written by you)

<details><summary>🟢 17.30 What is latency?</summary>

How long one request takes, from sending it to receiving the full response. In `camsim`, it's measured with `start := time.Now()` before `Post` and `time.Since(start)` after the body has been read.
</details>

<details><summary>🟢 17.31 What do p50, p90 and p99 mean?</summary>

Percentiles of latency. **p50** (the median): half the requests were faster than this. **p90**: 90% were faster. **p99**: 99% were faster; only the slowest 1% took longer. "p99 = 2ms" means 99 out of 100 requests finished within 2ms.
</details>

<details><summary>🟢 17.32 Why report percentiles instead of the average?</summary>

An average hides the slow tail. If 99 requests take 1ms and one takes 1 second, the average is about 11ms, which describes no real request. p50 (1ms) and p99 (1 second) tell the true story: most are fast, a few are very slow. Users notice the slow ones.
</details>

<details><summary>🟢 17.33 What does `req_per_sec` measure, and how is it calculated?</summary>

Throughput: how many requests were handled per second. Total requests (all four counters added) divided by elapsed seconds. `float64` is needed because Go won't divide an integer by a decimal number directly.
</details>

<details><summary>🟡 17.34 Explain the nearest-rank percentile formula in `percentile`.</summary>

For `n` sorted values, the p-th percentile is the value at **position** `ceil(p/100 × n)`, counting from 1. `- 1` turns that position into a slice **index**, counting from 0. Example: 10 values, p50 → ceil(5) = position 5 → index 4.
</details>

<details><summary>🟡 17.35 What happened when you removed the `- 1`, and why did only p50 and p90 fail?</summary>

Position was used as an index, so every result was one step too far (p50 gave 6ms instead of 5ms). p99, p100 and "single value" still passed because the index went **past the end of the slice**, and the clamp `max(0, min(i, len-1))` pulled it back to the last item, which happened to be correct. The clamp hid the bug. Only middle values revealed it.
</details>

<details><summary>🟡 17.36 What lesson about testing does that experiment show?</summary>

Edge cases (empty, single value, p0, p100) catch crashes, but **middle cases** catch wrong math. A test table with only edge cases would have passed with the bug present. Good tests need both. Also: safety code like a clamp prevents crashes but doesn't make the result correct.
</details>

<details><summary>🟡 17.37 Why does `percentile` return 0 for an empty slice instead of crashing?</summary>

With no data (e.g. every request failed), `sorted[i]` would panic with "index out of range". Returning 0 keeps the program running and prints `0s`, which is honest: there was nothing to measure.
</details>

<details><summary>🟡 17.38 Why is the latency slice protected by a mutex when the counters use atomics?</summary>

An atomic counter update is one safe operation. `append` isn't: it may allocate a bigger array, copy the old values and change the length. Two goroutines appending at once can lose values or corrupt the slice. The mutex makes appends happen one at a time.
</details>

<details><summary>🟡 17.39 Why does `Latencies()` return a sorted **copy** (`slices.Clone`)?</summary>

`percentile` needs sorted data. Sorting the shared slice itself while holding the lock would work, but returning a copy means the caller can use it freely after the lock is released, while cameras keep appending to the original. The two never touch the same memory.
</details>

<details><summary>🟡 17.40 Why aren't network errors recorded as latencies?</summary>

A failed request has no real response time. A timeout would record 5 seconds and distort p99, making the server look slow when actually the request never completed. Recording them is also defensible, if you want to see the client's full experience. What matters is being able to explain the choice.
</details>

<details><summary>🟡 17.41 What does `retryAfter` do with a missing or invalid header?</summary>

`strconv.Atoi("")` or `strconv.Atoi("soon")` returns an error, so it returns 0: no wait. A negative number also returns 0. Only a valid non-negative integer becomes a wait, e.g. `"1"` → 1 second.
</details>

<details><summary>🟡 17.42 After a 429, how does the camera wait without ignoring Ctrl+C?</summary>

```go
select {
case <-ctx.Done():
    return
case <-time.After(wait):
}
```
Whichever comes first wins. If the simulation ends during the wait, the camera returns immediately instead of finishing the wait.
</details>

<details><summary>🟡 17.43 Why `wait = max(wait, s.send(...events...))`?</summary>

On the same tick, both the heartbeat and the event can get a 429, each with its own `Retry-After`. The camera should respect the longer one. `max` is built into Go since 1.21.
</details>

<details><summary>🟡 17.44 How does `TestRetryAfter` prove the waiting works?</summary>

The fake server always answers 429 with `Retry-After: 1`. One camera with a 10ms interval and a 300ms context should send exactly **one** request: after the first 429 it must wait 1 second, and the context ends first. Without the wait, it would send about 30.
</details>

<details><summary>🔴 17.45 `Retry-After` can also be an HTTP date. What happens if a server sends one?</summary>

`strconv.Atoi("Wed, 21 Oct 2026 07:28:00 GMT")` fails, so `retryAfter` returns 0 and the camera doesn't wait. Vigil always sends seconds, so it works here, but a general-purpose client would also parse dates with `http.ParseTime`.
</details>

<details><summary>🔴 17.46 Is respecting `Retry-After` alone enough to avoid a retry storm?</summary>

Not fully. If many cameras get a 429 at the same moment with `Retry-After: 1`, they all retry together 1 second later. Adding **jitter** (a small random extra delay) spreads them out, and **exponential backoff** (waiting longer after each repeated 429) gives an overloaded server more room.
</details>

<details><summary>🔴 17.47 The latency slice grows with every request. When does that become a problem?</summary>

Each `time.Duration` is 8 bytes. 10 million requests is about 80 MB, plus extra during sorting. For long or huge runs, a **histogram** (counting requests in latency buckets) uses fixed memory and still gives approximate percentiles. Tools like HdrHistogram exist for exactly this.
</details>

<details><summary>🔴 17.48 Latency is measured until the body is fully read. Why include reading the body?</summary>

That's when the response is actually complete. Measuring only until headers arrive would miss time spent sending the body. For Vigil's tiny responses the difference is small, but "time to full response" is what a client really experiences.
</details>

---

## 18. The camera registry

### 18A. Basics (Step 2.1)

<details><summary>🟢 18.1 What is the registry, and why does Vigil need it?</summary>

An in-memory record of every camera Vigil has heard from: its ID, when it was last seen, and whether it's online. Before it existed, Vigil accepted heartbeats and forgot them. Now it can answer "is cam-42 online?".
</details>

<details><summary>🟢 18.2 What's inside `CameraState`?</summary>

`CameraID`, `LastSeen` (the time of the latest heartbeat or event) and `Online`. For now `Online` is always `true`; Step 2.4 marks quiet cameras offline.
</details>

<details><summary>🟢 18.3 What data structure stores the cameras, and why?</summary>

A Go map from camera ID to `CameraState`. Looking up, adding or replacing a camera by ID takes constant time on average, no matter how many cameras exist.
</details>

<details><summary>🟢 18.4 Why must the map be created with `make` in `New()`?</summary>

A map's zero value is `nil`. Reading from a `nil` map is fine (you get zero values), but **writing** to one panics. `make` creates a real, empty map. (Slices are different: `append` works on a `nil` slice.)
</details>

<details><summary>🟢 18.5 What does `Touch` do?</summary>

Records that a camera was seen at a given time: adds it if new, or updates its `LastSeen`, and marks it online. It ignores times older than what's already recorded.
</details>

<details><summary>🟢 18.6 What does `c, ok := r.cameras[id]` mean?</summary>

The "comma ok" form of a map lookup. `c` is the stored value (or the zero value if missing), and `ok` says whether the key actually exists. Without `ok`, you couldn't tell "not found" apart from a camera whose fields happen to be zero.
</details>

### 18B. Locking and copies

<details><summary>🟡 18.7 Why does the registry need a lock at all?</summary>

Many workers update it at once, and HTTP handlers will read it. Go maps aren't safe for concurrent writes: two goroutines writing at once causes `fatal error: concurrent map writes`, which kills the whole program, and `recover` can't catch it.
</details>

<details><summary>🟡 18.8 Why does `Touch` use `Lock` but `Get`, `List` and `Len` use `RLock`?</summary>

`Touch` changes the map, so it needs exclusive access. The others only read, so many of them can run at the same time with read locks. An `RWMutex` allows "many readers or one writer".
</details>

<details><summary>🟡 18.9 Why `defer r.mu.Unlock()` instead of calling `Unlock` at the end?</summary>

`Touch` has an early `return`. With `defer`, the lock is released on every path, including the early return and even a panic. Forgetting to unlock on one path would freeze every later call forever.
</details>

<details><summary>🟡 18.10 Why does the map store `CameraState` values instead of `*CameraState` pointers?</summary>

So that `Get` and `List` return **copies**. With pointers, a caller would hold a pointer into the registry and could read `LastSeen` while a worker writes it: a data race outside any lock. With values, callers get their own copy, safe to use after the lock is released.
</details>

<details><summary>🟡 18.11 Is there a downside to storing values?</summary>

Every update writes a whole new `CameraState` into the map, and every read copies one. For a small struct (a string header, a time, a bool) that's very cheap. For a large struct, pointers plus careful locking might be worth it. Here, safety wins.
</details>

<details><summary>🟡 18.12 Why does `List` build a new slice instead of returning the map?</summary>

Returning the map would let callers read it without the lock while workers write it, which crashes. Building a slice of copies inside the lock gives callers a safe snapshot.
</details>

### 18C. Out-of-order updates

<details><summary>🟡 18.13 How can heartbeats from one camera be processed out of order?</summary>

Several workers take jobs from the queue in parallel. Heartbeat #1 might go to a slow worker and #2 to a fast one, so #2 updates the registry first. Network timing can also reorder requests.
</details>

<details><summary>🟡 18.14 What does `Touch` do about out-of-order updates, and why does it matter?</summary>

If the camera already has a **later** `LastSeen`, the older update is ignored, so `LastSeen` never moves backwards. Otherwise a late, old heartbeat could make a camera look like it hasn't been seen recently, and in Step 2.4 it could be wrongly marked offline.
</details>

<details><summary>🟡 18.15 Why does the test compare times with `.Equal` instead of `==`?</summary>

A `time.Time` contains a location and possibly a monotonic clock reading. Two `Time` values for the same instant can differ in those details, so `==` can say "different" when they're really the same moment. `.Equal` compares only the instant.
</details>

<details><summary>🟡 18.16 `TestTouchAndGet` compares structs with `got != want`, which contains a `time.Time`. Why does that work there?</summary>

Both values were built from the exact same `fixedNow` variable, so every internal field matches. Comparing times created separately (e.g. after time zone conversions) could fail, which is why `TestTouchNeverGoesBackwards` uses `.Equal`.
</details>

### 18D. The tests

<details><summary>🟡 18.17 Why does `TestList` check only counts, not which cameras come back in what order?</summary>

Go map iteration order is deliberately random, so `List` returns cameras in a different order each time. A test that depended on order would fail randomly.
</details>

<details><summary>🟡 18.18 What does `TestConcurrentTouch` prove?</summary>

50 goroutines each do 100 rounds of `Touch`, `Get` and `List` on 10 cameras, all at once. Run with `-race`, it proves the locking prevents data races and crashes. At the end exactly 10 cameras must exist: no lost or duplicated keys.
</details>

<details><summary>🟡 18.19 What happens if you remove the lock in `Touch` and run the concurrent test?</summary>

Most likely `fatal error: concurrent map writes`, or a race detector report. Unlike a panic, a fatal error can't be recovered: the program is simply killed.
</details>

### 18E. Advanced

<details><summary>🔴 18.20 Why is a single lock a problem at scale?</summary>

Every `Touch` from every worker waits for the same lock. With many CPU cores and thousands of heartbeats per second, workers spend time waiting in line instead of working. This is called **lock contention**. Step 2.2 splits the registry into shards, each with its own lock.
</details>

<details><summary>🔴 18.21 Why build the single-lock version first if it's going to be replaced?</summary>

It's the simplest correct version, and it's the **baseline** to measure against. Without it, you can't prove sharding actually helps, or by how much. "I benchmarked 1 shard vs. 256 and saw X" is far stronger than "sharding is faster".
</details>

<details><summary>🔴 18.22 Why not use `sync.Map` instead of a map plus a mutex?</summary>

`sync.Map` is designed for two specific cases: keys written once and read many times, or goroutines working on separate sets of keys. Vigil updates the same keys constantly, which isn't its strength. It's also untyped (`any`), so you lose type safety. A plain map with a lock is simpler and often faster for this pattern; the benchmark in Step 2.2 can confirm it.
</details>

<details><summary>🔴 18.23 The registry is in memory. What happens on restart?</summary>

It starts empty. Within one heartbeat interval (e.g. 5 seconds), every live camera sends again and reappears. That's acceptable because heartbeats are frequent; your README lists it as a known limitation. A persistent registry would need a database or snapshotting.
</details>

<details><summary>🔴 18.24 How much memory does the registry use for 1 million cameras?</summary>

Roughly: each entry holds a camera ID string (~10–20 bytes of data plus a 16-byte header), a `time.Time` (24 bytes), a bool, plus the map's own overhead per entry. Expect on the order of 100–150 bytes per camera, so around 100–150 MB for a million. It's worth measuring with a heap profile in Stage 4 rather than trusting an estimate.
</details>

### 18F. Sharding (Step 2.2)

<details><summary>🟢 18.25 What is sharding?</summary>

Splitting data into N independent pieces (shards), each with its own lock. Workers updating cameras in different shards don't wait for each other, so a single "hot" lock stops being a bottleneck.
</details>

<details><summary>🟢 18.26 How does Vigil decide which shard a camera belongs to?</summary>

It hashes the camera ID with FNV-1a into a 32-bit number, then takes the remainder when dividing by the shard count: `hash % N`. That gives an index from 0 to N−1.
</details>

<details><summary>🟢 18.27 Why must the same camera always land in the same shard?</summary>

`Touch("cam-7")` and `Get("cam-7")` must look in the same map. If the shard changed between calls, `Get` would look in the wrong map and report the camera as unknown. A hash function always gives the same output for the same input, which guarantees this.
</details>

<details><summary>🟡 18.28 Why does `shardFor` return `&r.shards[i]` and not `r.shards[i]`?</summary>

A shard contains a mutex. Returning it by value would **copy** the mutex, and locking the copy protects nothing: two goroutines would each lock their own copy and both write the real map. Returning a pointer means everyone locks the same mutex. `go vet` catches mutex copies.
</details>

<details><summary>🟡 18.29 In `New`, why `r.shards[i].cameras = make(...)` instead of `for _, s := range r.shards { s.cameras = make(...) }`?</summary>

`range` gives you a **copy** of each element. Setting `s.cameras` would change the copy, and the real shards would keep `nil` maps, which panic on the first write. Indexing writes into the real element.
</details>

<details><summary>🟡 18.30 Why don't `List` and `Len` use `defer` to unlock?</summary>

`defer` runs when the **function** returns, not at the end of each loop round. Inside a loop, every shard would stay locked until the whole scan finished, blocking every `Touch` in the meantime. Each shard is unlocked explicitly before moving to the next.
</details>

<details><summary>🟡 18.31 `List` locks one shard at a time. What's the tradeoff?</summary>

It never blocks the whole registry, but the result isn't a perfect snapshot: while it reads shard 5, shard 2 may already have changed. For listing cameras, that's acceptable. Getting a perfectly consistent snapshot would require locking every shard at once.
</details>

<details><summary>🟡 18.32 How do you read a benchmark line like `BenchmarkTouchParallel/shards=16-2   7951779   138.9 ns/op   0 B/op   0 allocs/op`?</summary>

Sub-benchmark `shards=16`, run with 2 cores (`-2`). It ran 7,951,779 times, each `Touch` took 138.9 nanoseconds on average, and allocated 0 bytes in 0 allocations. Lower ns/op is better.
</details>

<details><summary>🟡 18.33 What do `b.RunParallel` and `pb.Next()` do?</summary>

`RunParallel` runs the loop body on several goroutines at once (one per CPU core by default), creating real contention. Each goroutine calls `pb.Next()` to ask "should I do another one?" until Go has collected enough measurements.
</details>

<details><summary>🟡 18.34 Why use `-cpu 1,2,4,8` when benchmarking a lock?</summary>

Contention only exists when several cores run at once. With 1 core, sharding can't help, because nothing runs in parallel. Comparing results across core counts shows whether, and from how many cores, sharding pays off.
</details>

<details><summary>🔴 18.35 On a 2-core machine, sharding made `Touch` 2–3× slower than one lock. How can splitting a lock make things slower?</summary>

With few cores there's little contention to remove, and sharding has its own costs. When both cores write to different shards at once, the CPU caches must keep passing memory back and forth between cores. With one lock, Go's mutex lets goroutines take turns quickly and the data stays "hot" in one core's cache. Sharding pays off only when contention is the real bottleneck: many cores, many updates. The lesson: measure; don't assume an optimization helps.
</details>

<details><summary>🔴 18.36 What is false sharing, and was it the cause here?</summary>

Two cores writing different variables that sit on the same 64-byte **cache line** slow each other down, because the hardware moves whole lines between cores. A shard is 32 bytes, so two shards share a line. The test: pad each shard to 64 bytes. That changed nothing, so false sharing was **ruled out** as the main cause. Testing a hypothesis and ruling it out is valuable work.
</details>

<details><summary>🔴 18.37 What was wrong with the first version of the benchmark?</summary>

Every goroutine started at `i := 0` and walked the same ID list in the same order, so they constantly hit the **same camera in the same shard at the same moment**. That's an unrealistic worst case. Starting each goroutine at a random offset (`rand.IntN(len(ids))`) made sharded runs ~30% faster, though still slower than one lock on 2 cores. Benchmarks can have bugs too.
</details>

<details><summary>🔴 18.38 An interviewer asks: "So was sharding worth it?" How do you answer?</summary>

With your real numbers: "On my 8-core laptop, 256 shards gave about 4× the throughput of one lock (28.0M vs 6.9M `Touch`/s). On a 2-core VM it was slower than a single lock. I investigated: padding to rule out false sharing didn't help, and fixing a collision bug in my benchmark helped partly. My conclusion: sharding pays off when there's real lock contention, on many cores with heavy write traffic, and can cost more than it saves on small machines. I kept 256 as the default and made it configurable with `VIGIL_SHARDS` so it can be set to 1 where it doesn't help." Honest, measured, and shows judgment.
</details>

### 18G. Wiring the registry to the workers (Step 2.3)

<details><summary>🟢 18.39 What does `registryProcessor` do?</summary>

It's the `ingest.Processor` the workers now use instead of `logProcessor`. For a heartbeat, it calls `reg.Touch(cameraID, j.ReceivedAt)`. For an event, it touches the registry too (a camera that sends an event is alive) and logs the event, since MongoDB doesn't exist yet.
</details>

<details><summary>🟢 18.40 Why are heartbeats no longer logged, but events still are?</summary>

Heartbeats arrive thousands of times per second and would flood the logs; the registry now records them. Events are rare, and until MongoDB exists the log is the only place they're kept.
</details>

<details><summary>🟡 18.41 Why does `LastSeen` use `j.ReceivedAt` instead of the camera's `ts`?</summary>

Camera clocks drift or are simply wrong. "Last seen" must be measured on **one** clock, the server's, so that comparing it with "now" (for offline detection in Step 2.4) is meaningful. The camera's `ts` is still kept on events as "when it happened", which is a different question.
</details>

<details><summary>🟡 18.42 Why does `registryProcessor` live in `cmd/vigil` and not in `registry` or `ingest`?</summary>

It's glue between two packages. If `registry` imported `ingest` (or the other way round), they'd be tied together, and one couldn't be reused without the other. Keeping the glue in `main`, which already imports both, lets each package stay independent.
</details>

<details><summary>🟡 18.43 Why does `registryProcessor` hold `*registry.Registry` (a pointer) but use a value receiver?</summary>

The registry contains mutexes, so it must never be copied: everyone must share the one real registry through a pointer. The processor struct itself is just that one pointer, so copying the processor (value receiver) copies only the pointer, which is cheap and safe.
</details>

<details><summary>⭐ 🟡 18.44 IMPORTANT: How does `TestRegistryProcessor` protect the "use server time" decision?</summary>

The camera's `ts` is set **one hour earlier** than `ReceivedAt`. If someone changed the processor to use `j.Heartbeat.TS`, `LastSeen` would be an hour off and the test would fail.

**The test protects the decision, not just the code.** A test that used the same time for both fields would pass with either implementation, so it couldn't tell right from wrong. Choosing test data where the right and wrong answers **differ** is what makes a test meaningful.

**Use this in interviews:** "When I test a design decision, I pick inputs where the correct choice and the tempting wrong choice give different results. For example, in my registry processor test the camera timestamp is an hour off from the server time, so the test fails if anyone switches to the camera's clock."
</details>

<details><summary>⭐ 🔴 18.45 IMPORTANT: What general testing principle does 18.44 show, and where else in Vigil does it appear?</summary>

**A test is only useful if it can fail when the code is wrong.** Pick test data so that a plausible bug produces a different result. Other examples in Vigil:

- **The encode-failure test uses 202, not 200** (question 8.10): a recorder defaults to 200, so 200 couldn't prove `WriteHeader` ran.
- **`TestReadyz` tests both 8/10 and 9/10** (question 16.18): only the pair catches `>=` vs `>`.
- **`TestPercentile` includes p50 and p90** (question 17.36): edge cases alone passed even with the off-by-one bug.
- **camsim's fake server answers events with 429** (question 17.22): so both counters get checked, not just one.

Each time, the question is the same: "if the code were broken in the most likely way, would this test notice?"
</details>

<details><summary>🟡 18.46 How can you check end to end that the registry is wired in?</summary>

Run Vigil, run `camsim -cameras 500 -duration 10s`, then press Ctrl+C on Vigil. The `drain complete` log line includes `"cameras":500`: every simulated camera reached the registry through HTTP → queue → worker → `registryProcessor`.
</details>

### 18H. Offline detection: the hybrid design (Step 2.4)

<details><summary>🟢 18.47 What does "offline detection" mean in Vigil?</summary>

Deciding that a camera is offline because Vigil hasn't heard from it for longer than `VIGIL_OFFLINE_AFTER` (default 30s), and announcing that change in the logs. When the camera sends a heartbeat again, it's back online, and that's announced too.
</details>

<details><summary>⭐ 🟢 18.48 Why can't offline detection happen inside `Touch`?</summary>

**A dead camera never sends anything,** so it never calls `Touch`. Any check inside `Touch` only runs for cameras that are alive. Something has to look at the camera from the outside, without waiting for the camera to act: a background goroutine with its own timer.
</details>

<details><summary>⭐ 🟡 18.49 What are the two halves of Vigil's hybrid design?</summary>

1. **Status is derived on read.** `Get` and `List` compute `Online = now − lastSeen ≤ offlineAfter` at the moment someone asks. Always exact; nothing stored.
2. **Transitions are announced by a background tracker.** Every `offlineAfter/3`, `MarkOffline` finds cameras that are quiet and not yet announced, marks them, and logs "camera offline". `Touch` logs "camera back online" when a marked camera sends again.
</details>

<details><summary>⭐ 🟡 18.50 If `Online` is computed from `lastSeen`, why store `markedOffline` at all?</summary>

It answers a different question: not "is it offline?" but "**have we already announced** that it's offline?". Without it, the tracker would log every quiet camera on every scan, and `Touch` couldn't know whether to announce "back online".
</details>

<details><summary>🟡 18.51 What's the difference between `camera` and `CameraState`?</summary>

`camera` (lowercase, private) is what's **stored**: `lastSeen` and `markedOffline`. `CameraState` (public) is what callers **receive**: `CameraID`, `LastSeen`, and a computed `Online`. Keeping the stored shape private lets the registry change how it stores things without affecting callers.
</details>

<details><summary>🟡 18.52 Why do `Get` and `List` now take a `now` argument?</summary>

They compute `Online` by comparing `lastSeen` with the current time. Passing `now` in, instead of calling `time.Now()` inside, keeps tests deterministic: the same clock-injection idea as `Validate(now)` and `MarkOffline(now)`.
</details>

<details><summary>🟡 18.53 How does `Touch` know a camera is "back online"?</summary>

It reads the old entry first (`c, ok := s.cameras[id]`), overwrites it with `camera{lastSeen: at}` (which resets `markedOffline` to its zero value, `false`), and returns `ok && c.markedOffline`: true only if the camera existed **and** had been announced offline before this heartbeat.
</details>

<details><summary>🟡 18.54 Why does `Touch` check `ok` in `return ok && c.markedOffline`, when an unknown camera's `c` is a zero value with `markedOffline == false` anyway?</summary>

The result is the same today, so the test still passes without `ok`. But `ok` states the intent clearly ("a brand-new camera is never *back* online") and doesn't rely on what the zero value happens to be. Clear intent over relying on a coincidence.
</details>

<details><summary>⭐ 🟡 18.55 Why does `MarkOffline` need `s.cameras[id] = c`?</summary>

The map stores **values**, so `c` is a copy. Setting `c.markedOffline = true` changes only the copy. Without writing it back, the map never changes, and every scan would announce the same cameras again.
</details>

<details><summary>🟡 18.56 With `VIGIL_OFFLINE_AFTER=30s`, how quickly is a dead camera detected?</summary>

**Asking** (via `Get`/`List`) shows it offline as soon as 30s have passed, exactly. The **announcement** comes at the next tracker scan, so between 30 and 40 seconds (scans run every `offlineAfter/3` = 10s).
</details>

<details><summary>⭐ 🟡 18.57 Why can't `TestRunOfflineTrackerStopsOnCancel` just check `Get(...).Online`?</summary>

`Get` computes `Online` by itself, so it would report "offline" even if the tracker never ran. The test would pass without testing the tracker. Instead it reads the internal `markedOffline` flag, which **only** the tracker sets. Same principle as 18.45: make sure the test can fail.
</details>

<details><summary>🟡 18.58 Why does the tracker use the signal context, while the pool uses `context.Background()`?</summary>

The pool has queued jobs that must be drained before stopping, so the signal must not stop it. The tracker has no unfinished work: stopping it immediately on Ctrl+C loses nothing.
</details>

<details><summary>🔴 18.59 Is there a race between `Touch` and `MarkOffline` on the same camera?</summary>

No. Both take the same shard's write lock, so they run one after the other. If `Touch` runs first, the camera is fresh and isn't marked. If `MarkOffline` runs first, it marks the camera, and the next `Touch` reports "back online". Either order gives a correct result, and `TestConcurrentTouch` runs them concurrently under `-race`.
</details>

<details><summary>🔴 18.60 A camera's heartbeat interval is 5s and `VIGIL_OFFLINE_AFTER` is 6s. What could go wrong?</summary>

Normal network delays or a briefly busy queue could make a healthy camera look offline for a moment, so it would flap between "offline" and "back online", flooding logs and alerts. The offline limit should be several heartbeat intervals (the default 30s is 6 intervals of 5s), so one or two missed heartbeats don't trigger an alert.
</details>

<details><summary>🔴 18.61 What happens to the logs if 10,000 cameras lose power at once (a site-wide outage)?</summary>

The next scan logs 10,000 "camera offline" lines at once, and the same again when power returns. One line per camera is fine for normal operation, but a real system would also detect the pattern and send **one** grouped alert ("site X: 10,000 cameras offline") instead of 10,000 separate ones.
</details>

---

## 19. ⭐ Deep dives: questions you asked

Questions that came up while building Vigil. They're asked often in interviews, so all of them are marked important.

### 19A. Duplicate events and idempotency

<details><summary>⭐ 🟢 19.1 Does Vigil avoid duplicate events today?</summary>

**Not yet.** Events are only logged right now, so if a camera sends the same event twice, both copies are accepted and logged. Duplicate handling arrives with MongoDB storage (Step 2.7). In interviews, say this plainly: be clear about what's built and what's planned.
</details>

<details><summary>⭐ 🟢 19.2 Where do duplicate events come from?</summary>

Mainly from **retries after a timeout**. The camera sends an event, Vigil accepts it, but the reply is lost on the network. The camera can't tell "my request was lost" apart from "the reply was lost", so it retries, and the same event arrives twice. Later, Kafka's at-least-once delivery is another source: a consumer that crashes after writing but before saving its progress reads the same events again.
</details>

<details><summary>⭐ 🟢 19.3 Does a retry after a 429 create a duplicate?</summary>

No. A 429 means Vigil **rejected** the event and never queued it, so the retry is the first real copy. Only a retry after an **uncertain** failure (a timeout, a dropped connection) can create a duplicate, because the first copy might have been accepted.
</details>

<details><summary>⭐ 🟢 19.4 What does "idempotent" mean?</summary>

Doing something twice has the same effect as doing it once. Storing an event should be idempotent, so retries are always safe.
</details>

<details><summary>⭐ 🟡 19.5 Why is it essential that the camera creates `event_id`, not the server?</summary>

A retry then carries the **same** ID as the original, so the server can recognize it. If the server generated IDs, each copy would get a new ID and the two would look like different events, with no way to tell them apart.
</details>

<details><summary>⭐ 🟡 19.6 How will Vigil drop duplicates once MongoDB exists?</summary>

A **unique index** on the event ID. The first copy is inserted; the second is refused with a duplicate-key error (code 11000), and Vigil treats that error as **success**, because the event is already stored. The batch writer uses `InsertMany` with `ordered: false`, so one duplicate doesn't stop the rest of the batch, and duplicate-key errors don't trigger retries or the circuit breaker.
</details>

<details><summary>⭐ 🟡 19.7 Why check for duplicates in the database instead of in Vigil's memory?</summary>

The database survives restarts and is shared by every Vigil instance. A unique index checks atomically inside the database, so two copies arriving at the same instant on two different servers still can't both be inserted. An in-memory set would forget everything on restart and only know about its own instance.
</details>

<details><summary>⭐ 🔴 19.8 What goes wrong if two different cameras send the same `event_id`, and how do you fix it?</summary>

With a unique index on `event_id` alone, the second camera's event is dropped as a "duplicate", which is real data loss. Fix: make the index unique on **`(camera_id, event_id)` together**, so IDs only need to be unique per camera. You can't control what real cameras send, so this is the safer choice. Raising it yourself in an interview shows depth.
</details>

<details><summary>⭐ 🔴 19.9 Compare a unique index with an in-memory cache of recent event IDs.</summary>

| | Unique index | In-memory recent-ID cache |
|---|---|---|
| Survives restarts | yes | no |
| Works across instances | yes | no |
| Memory | in the database | grows unless old IDs expire |
| Speed | a database check per insert | very fast |

Some systems use both: a cache to catch most duplicates cheaply, and the index as the final guarantee.
</details>

<details><summary>⭐ 🟡 19.10 Why don't heartbeats need deduplication?</summary>

They're **naturally idempotent**. A duplicate heartbeat calls `Touch` twice with almost the same time, and `Touch` never moves `LastSeen` backwards, so the result is the same as one call.
</details>

### 19B. Atomics vs. mutexes (from `TestSimRun`)

<details><summary>⭐ 🟢 19.11 Why does `TestSimRun` need any protection at all?</summary>

`httptest.NewServer` handles every request in its own goroutine. With several cameras sending at once, several handler goroutines run at the same time and touch the same counters and maps. Without protection, that's a data race.
</details>

<details><summary>⭐ 🟢 19.12 Why are the counters atomics?</summary>

Each counter is **one number**, and the only operation is "add 1". An atomic does that in one step that can't be interrupted. No other step needs to happen together with it, so an atomic is enough, and lighter than a lock.
</details>

<details><summary>⭐ 🟡 19.13 Every camera has a different ID, so no two goroutines write the same key. Why do the maps still need a mutex?</summary>

The lock protects **the map as a whole**, not one key. A Go map keeps internal bookkeeping (entry count, where each entry lives), and when it gets full it **grows**, copying every entry to a bigger table. If one goroutine is growing the map while another writes, entries can be lost or the map corrupted. Go detects this and kills the program with `fatal error: concurrent map writes`, even when every key is different. Rule: if two goroutines might write the same map at the same time, use a lock, whatever the keys.
</details>

<details><summary>⭐ 🟡 19.14 How can you prove that different keys don't make a map safe?</summary>

Run 10 goroutines that each write 10,000 **unique** keys (`goroutine-3-key-...`) into one map without a lock. It almost always crashes with `fatal error: concurrent map writes`. Add a mutex around the write, and it finishes with all 100,000 entries.
</details>

<details><summary>⭐ 🟡 19.15 Why does the duplicate-ID check need the check and the write inside the same lock?</summary>

It's **check-then-act**. If two goroutines with the same (buggy) ID both checked "not seen" before either wrote "seen", the duplicate would go unnoticed and the test would pass despite the bug. Holding the lock across both steps makes them one unit, so the second goroutine always sees the first one's entry. It's the same reason `TrySubmit` holds its lock across the `closed` check and the send.
</details>

<details><summary>⭐ 🟡 19.16 What's the general rule for choosing an atomic or a mutex?</summary>

| Shared data | Operation | Tool |
|---|---|---|
| One number or flag | add, read, set | atomic |
| A map, slice or struct | any write | mutex |
| Several steps that must happen together | a group | mutex |

An atomic protects **one** operation. A mutex protects **a group** of operations as one unit.
</details>

<details><summary>⭐ 🟡 19.17 Could the test use only a mutex? Only atomics?</summary>

**Only a mutex:** yes. Putting the counters under `mu` too would be correct, just slightly heavier. **Only atomics:** no. There's no atomic for a map, and atomics can't make the check-then-act a single unit.
</details>

<details><summary>⭐ 🟡 19.18 Where else in Vigil does this atomic/mutex split appear?</summary>

| Where | Atomic for | Mutex for |
|---|---|---|
| camsim's `Sim` | result counters | the `latencies` slice (`append` isn't one step) |
| `ingest.Pool` | `panics` counter | `closed` flag + channel send |
| `api.Handler` | `shuttingDown` flag | not needed |
| `registry` | none | each shard's map |
</details>

<details><summary>🔴 19.19 At the end of `TestSimRun`, all requests are finished. Why still lock before reading the maps?</summary>

It makes the "reads happen after the writes" ordering explicit, for Go and for the race detector, and keeps the test safe if it ever changes so a handler could still be running. Locking reads of shared data is a habit worth keeping even when it seems unnecessary.
</details>

### 19C. `json.NewDecoder` vs. `json.Unmarshal`

<details><summary>⭐ 🟢 19.20 What's the basic difference between `json.Unmarshal` and `json.NewDecoder`?</summary>

`Unmarshal(data, &v)` decodes a `[]byte` that's already in memory. `NewDecoder(r).Decode(&v)` reads from an `io.Reader`, any stream of bytes, such as a request body, a file or a network connection.
</details>

<details><summary>⭐ 🟢 19.21 Why is a decoder the natural choice for `r.Body`?</summary>

`r.Body` is an `io.Reader`, not a `[]byte`. With `Unmarshal` you'd first need `io.ReadAll(r.Body)`, then decode. A decoder reads and decodes in one step.
</details>

<details><summary>⭐ 🟡 19.22 What does a decoder let `decodeJSON` do that `Unmarshal` can't?</summary>

1. **`DisallowUnknownFields()`**: reject misspelled or unexpected fields like `"camera_Id"` or `"battery"`. `Unmarshal` always ignores unknown fields silently.
2. **Read a second value** (`dec.Decode(&struct{}{})`) to detect trailing data after the first object.
</details>

<details><summary>🟡 19.23 Does `Unmarshal` accept trailing data like `{"a":1}{"b":2}`?</summary>

No, it rejects it on its own ("invalid character after top-level value"). The decoder reads only one value per `Decode` call, so `decodeJSON` adds the trailing check itself. Since `DisallowUnknownFields` requires a decoder anyway, that small extra check is the price.
</details>

<details><summary>🟡 19.24 How do the two report an empty body?</summary>

A decoder returns `io.EOF`. `Unmarshal` returns "unexpected end of JSON input". `describeDecodeError` uses `errors.Is(err, io.EOF)` to give the clear message "request body is empty".
</details>

<details><summary>⭐ 🔴 19.25 Does using a decoder save memory?</summary>

Not for a single JSON object: the decoder buffers the whole value internally, just as `Unmarshal` needs the whole `[]byte`. What actually bounds memory in Vigil is **`http.MaxBytesReader`** (the 1 MB limit), which works with either approach. A decoder only saves memory when reading many values one after another from a long stream.
</details>

<details><summary>⭐ 🟡 19.26 Where does Vigil use each of the four JSON tools, and why?</summary>

| Place | Uses | Why |
|---|---|---|
| `decodeJSON` (handlers) | Decoder | reads the `r.Body` stream; needs `DisallowUnknownFields` |
| `TestSimRun` fake server | Decoder | same; rejects unknown fields to check camsim sends clean JSON |
| `writeJSON` (responses) | Encoder | writes straight into the response stream |
| camsim's `send` | `json.Marshal` | needs a `[]byte` to wrap in `bytes.NewReader` for `client.Post` |

Rule: use a decoder or encoder for **streams**; use `Unmarshal` or `Marshal` for **bytes in memory**, or when you need the bytes for something else.
</details>

### 19D. Derive on read vs. background tracker

<details><summary>⭐ 🟡 19.27 What does "derive the value on read" (lazy evaluation) mean?</summary>

Don't store a value that can be computed; compute it when someone asks. For Vigil: don't store `Online`, compute `now − lastSeen ≤ offlineAfter` on every `Get` or `List`. The result is always exact and needs no background work to keep it up to date.
</details>

<details><summary>⭐ 🟡 19.28 Compare deriving status on read with a background tracker.</summary>

| | Derive on read | Background tracker |
|---|---|---|
| Accuracy when asked | always exact | up to one scan interval late |
| Background work | none | scans every camera every interval |
| Notices a camera going offline by itself | **no** | **yes**: can log or alert |
| Cost of listing offline cameras | compare every camera's time per request | read a stored flag |

The key difference: only the tracker **notices changes by itself**. Derived status only tells you when you ask.
</details>

<details><summary>⭐ 🔴 19.29 Why did Vigil combine both?</summary>

Each covers the other's weakness. Derived status makes every answer exact. The tracker makes Vigil **react** when a camera dies, which a monitoring system must do: alert someone, not wait to be asked. The stored `markedOffline` flag exists only to announce each transition once.

**Interview version:** "I considered computing offline status only on read: simpler and always exact. But a dead camera never sends anything, so nothing would notice the transition. A monitoring system needs to alert, so I combined both: status derived on read for accuracy, and a background tracker that announces transitions."
</details>

---

## 20. MongoDB connection and dependencies (Step 2.6)

### 20A. Dependencies: `go.mod` and `go.sum`

<details><summary>🟢 20.1 What changed in `go.mod` when you added the MongoDB driver?</summary>

A `require go.mongodb.org/mongo-driver/v2 v2.11.0` line appeared, plus a second `require` block of `// indirect` packages, and the `go` line moved to `1.25.0`. Until this step, Vigil used only the standard library and had no `require` lines at all.
</details>

<details><summary>🟢 20.2 What is `go.sum`, and why must it be committed?</summary>

It records cryptographic checksums of every dependency version Vigil uses. When anyone (or CI) builds, Go checks that the downloaded code matches those checksums exactly, so builds are reproducible and tampered downloads are rejected. Without it in the repo, CI can't verify the dependencies and the build fails.
</details>

<details><summary>🟢 20.3 What does `// indirect` mean in `go.mod`?</summary>

Packages Vigil doesn't import directly, but which the MongoDB driver needs (for example compression and authentication libraries). Go records them so the full set of versions is pinned.
</details>

<details><summary>🟡 20.4 Why did `go get` change the `go` line to `1.25.0`?</summary>

The driver version requires Go 1.25 or newer, and a module can't require less than its dependencies need. Go raised the minimum automatically. CI reads the version from `go.mod` (`go-version-file`), so it installs 1.25 by itself; a developer with an older Go gets the right toolchain downloaded automatically.
</details>

<details><summary>⭐ 🟡 20.5 What's the cost of adding a dependency? Why was this one worth it?</summary>

Every dependency is code you didn't write but must trust, update and secure, and it can raise your minimum Go version (it did here). Vigil stayed standard-library-only until it truly needed something it can't reasonably build itself: talking MongoDB's wire protocol. The official driver is maintained by MongoDB itself, which makes it the safest choice.
</details>

### 20B. Connecting

<details><summary>⭐ 🟢 20.6 Why isn't `mongo.Connect` enough to know MongoDB is reachable?</summary>

`mongo.Connect` only sets up the client and its connection pool; it returns immediately, without talking to the server. Connections are opened lazily, when first needed. Only `Ping` sends a real request and proves the server answers. That's why `Connect` in `store/mongo.go` always pings.
</details>

<details><summary>🟢 20.7 What does `client.Ping(ctx, nil)` do?</summary>

Sends a tiny command to the server and waits for a reply, up to `ctx`'s deadline. `nil` means "use the default read preference" (the primary server).
</details>

<details><summary>🟡 20.8 Why should the whole program share one MongoDB client?</summary>

The client keeps a **connection pool** and is safe for many goroutines at once. Creating a client per request would open new connections every time, which is slow and could exhaust the server's connection limit. Same idea as camsim's single shared `http.Client`.
</details>

<details><summary>🟡 20.9 After a failed ping, why does `Connect` disconnect with a fresh `context.Background()` timeout instead of the caller's `ctx`?</summary>

The ping usually failed **because** the caller's context ran out. Disconnecting with that expired context would give up immediately and could leave resources open. A fresh context with its own 5-second limit lets cleanup actually happen. The same "fresh context for cleanup" rule as `srv.Shutdown`.
</details>

<details><summary>🟡 20.10 Why is the connect context built from the signal context (`ctx`) and not `Background()`?</summary>

If MongoDB is slow and you press Ctrl+C during startup, the connect attempt stops immediately instead of waiting out the full 5 seconds.
</details>

<details><summary>🟡 20.11 Why does `Connect` wrap errors as "new client: ..." and "ping mongodb: ..."?</summary>

The two failures mean different things: a bad URI (a config mistake) vs. a server that doesn't answer (it's down or unreachable). Different prefixes tell you immediately which one happened, and the unit test checks for each.
</details>

### 20C. Design decisions

<details><summary>⭐ 🟡 20.12 Why does Vigil fail fast (refuse to start) when MongoDB is down?</summary>

For now, it's the simplest honest behaviour: a clear "connect mongodb: ..." error and exit code 1, so the problem is noticed at once. Kubernetes would restart Vigil until MongoDB is reachable. It's a **temporary** decision: Stage 3's fallback buffer will let Vigil keep accepting events while MongoDB is down. Say that explicitly in an interview.
</details>

<details><summary>⭐ 🟡 20.13 Why is MongoDB not part of `/readyz`?</summary>

Accepting a request doesn't need the database: events go into the in-memory queue first. Failing readiness on a short database blip would push all traffic away from every instance for no reason. A dependency belongs in readiness only if the service can't do useful work without it.
</details>

<details><summary>⭐ 🟢 20.14 Why must Vigil never log the full MongoDB URI?</summary>

A real URI often contains credentials: `mongodb://user:password@host`. Logs are read by many people, shipped to other systems and kept for a long time. Vigil logs only the database name. Treat any connection string as a secret.
</details>

<details><summary>⭐ 🟡 20.15 Why is the store closed last, after the pool drains?</summary>

From Step 2.9, draining the pool will write the last events to MongoDB. Closing the connection before that would make those final writes fail. The rule again: stop producers before consumers, and close a resource only after everything that uses it has finished.
</details>

<details><summary>🟡 20.16 Why does the database name come from config (`VIGIL_MONGO_DB`)?</summary>

So different environments (development, tests, production) can use different databases on the same server without code changes. The integration test uses `vigil_test`, so it never touches real data.
</details>

### 20D. Testing with a database

<details><summary>⭐ 🟢 20.17 What's the difference between a unit test and an integration test here?</summary>

**Unit tests** (`mongo_test.go`) need nothing: they check that a bad URI and an unreachable server fail correctly. They're fast and run everywhere, including CI. **Integration tests** (`mongo_integration_test.go`) talk to a real MongoDB, so they catch what fakes can't, but they need a running server.
</details>

<details><summary>🟡 20.18 What does `//go:build integration` do?</summary>

It's a **build tag**: the file is only compiled when you run `go test -tags integration`. Normal `go test ./...` and CI skip it, so they stay fast and don't need MongoDB. You run it by hand when you want to check against the real thing.
</details>

<details><summary>🟡 20.19 Why does the integration test call `t.Skip` when `VIGIL_MONGO_URI` is unset?</summary>

So running it without a database gives a clear "skipped" instead of a confusing failure. The test says what it needs, and does nothing if it isn't there.
</details>

<details><summary>🟡 20.20 Why does the unit test use `mongodb://127.0.0.1:1`?</summary>

Port 1 on your own machine has nothing listening, so the connection is refused almost instantly. It's a reliable "unreachable server" that needs no network and no real database. The 500ms context and the "well under 5 seconds" check prove `Connect` respects its deadline instead of hanging.
</details>

<details><summary>🔴 20.21 What would you add to CI to run the integration tests too?</summary>

A MongoDB **service container** in the GitHub Actions workflow (`services: mongodb: image: mongo:7`), `VIGIL_MONGO_URI` pointing at it, and a step running `go test -tags integration ./...`. That gives every push a real-database check, at the cost of slower CI.
</details>

<details><summary>🔴 20.22 Does the "events" collection exist after `Connect`?</summary>

Not necessarily. MongoDB creates databases and collections **lazily**: the first insert, or creating an index (Step 2.7), creates them. `Collection("events")` only creates a handle in Go; it doesn't contact the server.
</details>

---

## 21. Event documents and indexes (Step 2.7)

### 21A. The event document

<details><summary>⭐ 🟢 21.1 What is `eventDoc`, and why not store `model.Event` directly?</summary>

`eventDoc` is the shape of an event **as stored in MongoDB**, with `bson` tags. `model.Event` is the shape of the **HTTP request** (JSON). Keeping them separate means the API and the database can change independently: renaming a JSON field won't silently rename a database field and break old documents. `toDoc` is the one place where one becomes the other.
</details>

<details><summary>⭐ 🟢 21.2 What is the difference between `ts` and `received_at`?</summary>

`ts` is when the **camera** says the event happened (camera clock, may be wrong or late). `received_at` is when **Vigil** received it (server clock, trustworthy). Queries like "what happened at 3pm" use `ts`; deleting old data uses `received_at`, because a camera with a broken clock must not be able to keep its data forever or get it deleted instantly.
</details>

<details><summary>🟢 21.3 What does `omitempty` do on `meta`?</summary>

If the map is nil or empty, the field is left out of the stored document entirely instead of being saved as `null` or `{}`. Smaller documents, cleaner data.
</details>

### 21B. Indexes

<details><summary>🟢 21.4 What is an index, in one sentence?</summary>

A sorted lookup structure, like the index at the back of a book, that lets the database find matching documents without reading every document in the collection.
</details>

<details><summary>⭐ 🟢 21.5 What three indexes does Vigil create, and what is each one for?</summary>

**`camera_ts`** `{camera_id: 1, ts: -1}`: fast "latest events for camera X". **`camera_event_unique`** `{camera_id: 1, event_id: 1}`, unique: rejects the same event twice (idempotency). **`received_at_ttl`** `{received_at: 1}` with `expireAfterSeconds`: MongoDB deletes events older than the retention (7 days by default) automatically.
</details>

<details><summary>⭐ 🟡 21.6 Why does the order of fields in a compound index matter?</summary>

The index is sorted by the first field, then by the second inside each first value, like a phone book sorted by surname then first name. `{camera_id, ts}` serves "camera X, newest first" and "camera X" alone, but **not** "all cameras between 2 and 3pm" efficiently, because `ts` is only sorted *within* each camera.
</details>

<details><summary>🟡 21.7 Why `bson.D` and not `bson.M` for index keys?</summary>

`bson.M` is a Go map, and Go map iteration order is random, so the compound index could be created as `{ts, camera_id}` on some runs. `bson.D` is an ordered slice of key-value pairs, so the order you write is the order you get.
</details>

<details><summary>🟡 21.8 What does `-1` mean in `ts: -1`?</summary>

Descending order. Newest first, which matches the common query "latest events". For a single-field index direction rarely matters (MongoDB can walk it backwards), but in compound indexes it affects which sorts can use the index.
</details>

<details><summary>⭐ 🟢 21.9 Why is the unique index on `camera_id + event_id`, not just `event_id`?</summary>

Event IDs are generated by each camera, so two different cameras can both produce `evt-1`. Only the pair is guaranteed unique. A unique index on `event_id` alone would wrongly reject a real event from another camera.
</details>

<details><summary>🟡 21.10 How does a TTL index actually delete documents?</summary>

A MongoDB background task runs about every 60 seconds and deletes documents whose date field is older than `expireAfterSeconds`. So deletion is **not exact to the second**: a document can live up to about a minute past its expiry. The field must be a date type.
</details>

<details><summary>🟡 21.11 Why convert the TTL with `int32(ttl.Seconds())`?</summary>

MongoDB stores `expireAfterSeconds` as a 32-bit integer of whole seconds, and the driver option takes an `int32`. A `time.Duration` is nanoseconds in an `int64`, so it must be converted.
</details>

<details><summary>⭐ 🟡 21.12 Is it safe to call `EnsureIndexes` on every startup?</summary>

Yes, **if the definitions haven't changed**. Creating an index that already exists with the same name and options does nothing. But if you change the TTL and restart, MongoDB sees the same name with different options and returns an error (`IndexOptionsConflict`). Fixing that needs `collMod` or dropping the index first.
</details>

<details><summary>🟢 21.13 Why did `mongosh` say `ns does not exist: vigil.events` before Vigil had run?</summary>

MongoDB creates databases and collections lazily, on first write. Until `EnsureIndexes` (or an insert) touched `vigil.events`, the collection didn't exist yet.
</details>

<details><summary>🟢 21.14 Why did `getIndexes()` show four indexes when Vigil creates three?</summary>

MongoDB always creates an `_id_` index on every collection automatically. The other three are Vigil's.
</details>

<details><summary>🔴 21.15 What does an index cost?</summary>

Every insert must also update every index, so writes get slower and indexes take disk and memory. Only add indexes that a real query needs. Vigil's three each serve a specific purpose: a query, idempotency, and retention.
</details>

---

## 22. The batch writer (Step 2.8)

### 22A. Why batch at all

<details><summary>⭐ 🟢 22.1 In plain words, what did Step 2.8 change?</summary>

Before, events were received and **only logged**, then forgotten. Now they are **saved in MongoDB**. Instead of one database write per event, Vigil collects events into a batch and writes each batch with one `InsertMany` call.
</details>

<details><summary>🟢 22.2 Why is batching faster?</summary>

Every database call has a fixed cost: a network round trip and server work to accept the request. 500 single inserts pay it 500 times; one `InsertMany` of 500 pays it once. Like a bus carrying 50 people instead of 50 separate taxis.
</details>

<details><summary>⭐ 🟡 22.3 Why flush when the batch is full **or** when the timer fires, not just one of them?</summary>

Size only: under light traffic one event could wait forever for 499 more. Time only: under heavy traffic the batch could grow huge between ticks (too much memory, too big a request). Both together bound the **delay** (≤ 200ms) and the **batch size** (≤ 500).
</details>

<details><summary>🟡 22.4 What is the trade-off of batching?</summary>

Latency and risk for throughput. An event can wait up to the interval before it's written, and if the process is killed hard (not a graceful shutdown), events sitting in the batch in memory are lost.
</details>

### 22B. `InsertEvents`, unordered inserts and duplicates

<details><summary>⭐ 🟢 22.5 What does `ordered: false` do in `InsertMany`?</summary>

An **ordered** insert stops at the first error, so one duplicate at position 3 leaves positions 4–500 unwritten. **Unordered** keeps going, inserts everything it can, and reports only the documents that failed.
</details>

<details><summary>⭐ 🟡 22.6 Why are duplicate-key errors treated as success?</summary>

A duplicate means that exact event (same camera + event ID) is **already stored**. The goal, "this event is in the database", is achieved. This makes retries safe: a camera or a future Vigil retry can resend without creating copies or errors. That's idempotency.
</details>

<details><summary>🟡 22.7 What is error code 11000?</summary>

MongoDB's duplicate-key error: an insert broke a unique index. Vigil gives it a named constant (`duplicateKeyCode`) instead of a bare number.
</details>

<details><summary>⭐ 🟡 22.8 Why must `onlyDuplicates` check **every** write error, and the write concern error?</summary>

If a batch had 3 duplicates and 1 real failure (say, a document too large), treating the whole batch as success would silently lose that event. So it returns true only when there is at least one write error, all of them are 11000, and there is no write concern error (the server couldn't confirm durability).
</details>

<details><summary>🟡 22.9 What do `errors.As` and `mongo.BulkWriteException` do here?</summary>

`InsertMany` returns a plain `error`. `errors.As` checks whether that error (or anything it wraps) is a `BulkWriteException` and, if so, fills the variable so you can read its `WriteErrors` list and each error's `Code`.
</details>

<details><summary>🟢 22.10 Why does `InsertEvents` return early on an empty slice?</summary>

`InsertMany` with zero documents is an error in the driver. Returning nil is correct, cheap, and saves a network call.
</details>

### 22C. The batcher loop

<details><summary>⭐ 🟢 22.11 Describe the batcher's loop in a few sentences.</summary>

One goroutine runs a `select` on two things: the input channel and a ticker. A document arriving is appended to the batch; if the batch reaches `size`, it's flushed. A tick flushes whatever is waiting, unless the batch is empty. When the channel is closed, it flushes what's left and exits. Same shape as the worker and the offline tracker.
</details>

<details><summary>🟡 22.12 Why `case doc, ok := <-b.docs` and what does `!ok` mean?</summary>

Receiving from a **closed** channel returns immediately with the zero value and `ok == false`. That's how the loop learns `Close` was called and everything has been drained: final flush, then return.
</details>

<details><summary>🟡 22.13 Why make a **new** slice after each flush instead of `batch = batch[:0]`?</summary>

`batch[:0]` reuses the same underlying array. If anything still holds the old slice (a driver buffer, a future async retry), the next appends would overwrite its data. A fresh slice removes the question. The cost is one allocation per flush, which is nothing compared with a database call.
</details>

<details><summary>⭐ 🟡 22.14 Why does each flush use `context.Background()` with a 5s timeout, not the app's context?</summary>

During shutdown the app's context is already cancelled, so using it would make the final flush fail instantly and lose the last events. A fresh context with a timeout lets the flush run, but never hang forever on a stuck database.
</details>

<details><summary>🟢 22.15 Why `defer ticker.Stop()`?</summary>

A ticker keeps resources until stopped. Stopping it when the goroutine exits avoids a leak.
</details>

<details><summary>🟢 22.16 Why are `written` and `failed` `atomic.Int64`?</summary>

They're updated by the batcher goroutine and read by `main` (for the log). Atomics make that safe without a mutex for a simple counter.
</details>

<details><summary>🟡 22.17 What is the `done` channel for?</summary>

`run` closes it when it exits (`defer close(b.done)`). `Close` waits on it, so `Close` returns only after the final flush is finished. Closing a channel is a broadcast: anyone waiting on it is released.
</details>

### 22D. `Add`, locks and backpressure

<details><summary>⭐ 🔴 22.18 Why does `Add` hold an `RLock` while sending to the channel?</summary>

So `Close` can never close the channel in the middle of a send. `Close` takes the full `Lock`, which waits for all `Add`s holding `RLock` to finish. Sending on a closed channel panics. This is the same pattern as `Pool.TrySubmit` from Step 1.9.
</details>

<details><summary>🔴 22.19 `Add` blocks while holding `RLock`. Can that deadlock `Close`?</summary>

`Close` waits for the lock while an `Add` is blocked on a full channel. That `Add` is released when the batcher goroutine reads from the channel, which it keeps doing (it doesn't need the lock). So it resolves as long as the goroutine is running and flushes finish, each bounded by the 5s timeout. Worth knowing for an interview: it's safe because the consumer never takes that lock.
</details>

<details><summary>⭐ 🔴 22.20 Trace what happens when MongoDB becomes slow, from the database to the camera.</summary>

Flushes take longer → the batcher reads its channel less often → the channel (capacity 500) fills → `Add` blocks → workers are stuck in `Process` → the pool's queue fills → `TrySubmit` returns false → the handler returns **429 with Retry-After** → camsim/cameras slow down. Pressure flows backwards instead of memory filling up until Vigil crashes.
</details>

<details><summary>🟡 22.21 `TrySubmit` never blocks but `Add` does. Why the difference?</summary>

`TrySubmit` runs inside an HTTP handler: blocking would hold connections open and pile up goroutines, so it rejects immediately with 429. `Add` runs in a worker: blocking there is exactly what makes the queue fill so that `TrySubmit` starts rejecting. Each choice fits its place in the chain.
</details>

<details><summary>🟢 22.22 Why does `Close` use `if !b.closed` before `close(b.docs)`?</summary>

So calling `Close` twice is safe. Closing an already-closed channel panics.
</details>

### 22E. Wiring and shutdown order

<details><summary>⭐ 🟢 22.23 What is the new shutdown order?</summary>

Readiness off → HTTP server stops accepting → pool drains its queue (workers push events into the batcher) → batcher closes (final flush) → MongoDB client closes. Each step stops a producer before its consumer.
</details>

<details><summary>🟡 22.24 What goes wrong if the batcher is closed **before** the pool drains?</summary>

Workers still processing queued jobs call `Add`, get `false`, and those events are dropped with a warning. Draining the pool first means every accepted event reaches the batcher.
</details>

<details><summary>🟡 22.25 What goes wrong if MongoDB is closed **before** the batcher?</summary>

The final flush has no connection and fails, so the last batch (up to 500 events) is lost and counted in `Failed()`.
</details>

<details><summary>🟢 22.26 Why was `registryProcessor` renamed to `processor`?</summary>

It now does two jobs, updating the registry and sending events to storage. The old name described only half of what it does.
</details>

<details><summary>🟡 22.27 Why is `eventSink` an interface defined in `cmd/vigil`, not in `store`?</summary>

Go style: the **consumer** defines the small interface it needs. The processor only needs `Add`, so tests can pass a `fakeSink` without MongoDB or a real batcher.
</details>

### 22F. Limits and testing

<details><summary>⭐ 🟢 22.28 What happens today to a batch that fails to write?</summary>

It is logged (size and error, never the documents) and its size is added to `Failed()`. The events are **lost**. No retry yet.
</details>

<details><summary>⭐ 🟡 22.29 Interview question: "What happens if MongoDB goes down?" Answer honestly for today's Vigil.</summary>

Heartbeats and the camera registry keep working (they're in memory). Event flushes fail after 5s each, those events are counted as failed and lost, and while flushes are slow, backpressure sends 429s to cameras. Stage 3 adds retries with backoff, a circuit breaker to fail fast, and a fallback buffer.
</details>

<details><summary>🔴 22.30 Why must batcher tests never rely on bare `time.Sleep`?</summary>

Sleep-based tests are flaky: too short fails on a slow CI machine, too long makes the suite slow. Tests should wait on a signal (a channel) or poll a condition with a deadline, so they pass as soon as the condition is true and fail clearly if it never becomes true.
</details>

<details><summary>🟡 22.31 How did you prove idempotency end to end?</summary>

Run camsim twice with the same settings. The camera and event IDs repeat, so the second run sends many exact repeats. The document count grows only by genuinely new events, and Vigil reports `failed=0`: the unique index rejected the repeats and `onlyDuplicates` treated that as success.
</details>

### 22G. Retries in camsim (Step 2.8C)

<details><summary>⭐ 🟢 22.32 How does camsim retry an event?</summary>

`sendEvent` is a loop: marshal the event once, `post` it, look at the outcome. Accepted → stop. Bad request → give up. 429 or network error → wait, then post the same bytes again. After `maxRetries` retries it gives up and counts the event as lost.
</details>

<details><summary>🟢 22.33 Why marshal the event once instead of on every attempt?</summary>

So every attempt sends byte-for-byte the same event: the same `event_id` and the original `ts`. Rebuilding it on each attempt risks a bug like a new `time.Now()`, which would record the wrong time and could create a different event.
</details>

<details><summary>⭐ 🟡 22.34 Which outcomes are retried, and why?</summary>

**429:** the server is busy, so later will work. **Network error:** the request may or may not have arrived, so resend. **Other statuses (e.g. 400):** not retried, because the same bytes will get the same answer.
</details>

<details><summary>⭐ 🟡 22.35 A network error happened but the event was actually saved. What happens on the retry?</summary>

The retry reaches Vigil and is queued normally. In the batch, MongoDB's unique index on `camera_id + event_id` refuses the copy with error 11000, `onlyDuplicates` treats that as success, and the database still holds one copy. This is exactly why retries require idempotency.
</details>

<details><summary>🟢 22.36 Does Vigil know that a request is a retry?</summary>

No. A retry is just another `POST /v1/events` with the same body. Only camsim knows (it counts `event_retries`). Vigil handles it like any request; the unique index takes care of copies.
</details>

<details><summary>⭐ 🟡 22.37 What is a thundering herd, and how do backoff and jitter prevent it?</summary>

If many clients are rejected together and all retry after exactly the same delay, they hit the server together again and get rejected again. Exponential backoff (100ms, 200ms, 400ms...) spreads retries over more time, and random jitter (up to half the delay extra) stops clients staying in sync.
</details>

<details><summary>🟡 22.38 Why does `Retry-After` take priority over backoff?</summary>

The server knows its own load best. If it says how long to wait, obey it; backoff is only the client's guess when there's no hint, such as after a network error.
</details>

<details><summary>🟡 22.39 Why cap the backoff at 2s and limit the number of retries?</summary>

Without a cap, doubling grows to minutes and the client effectively stops trying. Without a retry limit, a client keeps retrying forever against a server that's down. After the limit, the simulator gives up and counts the event as lost; a real camera would keep it in a local outbox.
</details>

<details><summary>🔴 22.40 How does `backoff` avoid overflow?</summary>

It doubles in a loop and stops as soon as the delay reaches half the cap, instead of computing `base << attempt`, which overflows `time.Duration` for a large attempt and can become negative. `rand.N(d/2+1)` adds jitter; the `+1` keeps the argument positive, because `rand.N` panics on zero.
</details>

<details><summary>🟡 22.41 Why must the wait between retries use `select` with `ctx.Done()`?</summary>

So the camera stops promptly when the simulation ends or Ctrl+C is pressed. A bare `time.Sleep(2s)` would keep thousands of goroutines alive until their sleeps finish. `TestSendEventStopsOnCancel` checks this.
</details>

<details><summary>🟡 22.42 What is the trade-off of retrying inside the camera's loop?</summary>

While retrying an event, the camera goroutine is blocked, so it skips heartbeat ticks. Fine for a simulator. A real camera would send heartbeats and retry events independently, with events in a local queue.
</details>

<details><summary>🟢 22.43 How do you check end to end that retries didn't create duplicates?</summary>

Run a deliberately tiny Vigil (small queue, few workers, separate database) so it returns 429s, run camsim, then compare: documents in MongoDB should equal `events − events_lost`.
</details>

---

## 23. Design decisions (planned stages)

These come from your README. The code doesn't exist yet, but interviewers will ask about any design in your README, so you must already be able to defend it. Each answer deepens as you build the stage.

<details><summary>🟢 23.1 What is backpressure?</summary>

When overloaded, push back on the sender (`429 Too Many Requests`) instead of accepting everything until you run out of memory.
</details>

<details><summary>🟡 23.2 Why a bounded channel instead of an unbounded queue?</summary>

An unbounded queue hides overload until the process runs out of memory, and it adds huge latency first. A bounded one makes overload visible right away (`429`), and clients can back off. The tradeoff is that some requests are rejected, so clients need retry logic.
</details>

<details><summary>🟡 23.3 What's the difference between worker count and queue size?</summary>

Workers limit how much work runs **at the same time**. Queue size limits how much work can **wait**. Too few workers → the queue fills. A huge queue → requests wait a long time before failing.
</details>

<details><summary>🟡 23.4 Why shard the registry instead of using one mutex?</summary>

With one mutex, every worker on every core waits for the same lock. With N shards, each with its own lock and chosen by a hash of `cameraID`, workers rarely collide. The tradeoff is more code, and the shard count must be measured, not guessed.
</details>

<details><summary>🟡 23.5 Why batch writes to MongoDB?</summary>

One `InsertMany` of 500 events costs far less than 500 separate inserts (fewer round trips, less overhead). Flushing by size *or* time limits both memory and latency. The tradeoff: events in an unflushed batch are lost on `kill -9`.
</details>

<details><summary>🟡 23.6 Why keep heartbeats in memory only?</summary>

They're high volume and only the latest one matters. Writing each to the database would waste most of its capacity. After a restart, the registry refills within one heartbeat interval.
</details>

<details><summary>🔴 23.7 Why use exponential backoff with jitter for retries?</summary>

Exponential backoff gives a failing dependency more time to recover with each attempt. Jitter (randomness) stops many clients that failed together from retrying at the same instant and knocking the dependency over again (thundering herd).
</details>

<details><summary>🔴 23.8 What does a circuit breaker do? Name its states.</summary>

It stops calling a dependency that keeps failing. **Closed:** normal. **Open:** after N failures, fail fast without calling, for a cooldown period. **Half-open:** let one trial call through. Success → closed, failure → open again.
</details>

<details><summary>🔴 23.9 Why would a single Vigil instance not handle 10 million cameras, and what would you change?</summary>

A single machine runs out of connections, CPU and memory, and it's a single point of failure. Changes: consistent-hash routing of cameras to nodes, regional ingest, persistent connections (gRPC or MQTT) instead of per-request HTTP, a durable queue (Kafka) before storage, sharded storage, jittered heartbeats, and SLO-based monitoring.
</details>

---

*New sections are added as you reach them: graceful shutdown, server timeouts, the worker pool, channels and `select`, `sync`, the registry, offline detection, MongoDB, retries, the circuit breaker, profiling.*
