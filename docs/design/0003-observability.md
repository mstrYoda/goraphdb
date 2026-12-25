# 0003: Observability

Status: implemented

## Goal

Someone who runs GoraphDB can tell whether it is healthy, what it is busy with
and why it is slow, without a second system, and without paying for it in
throughput.

## Decisions

- **Recording never takes a global lock.** Histograms are striped atomics with
  fixed buckets. Statement statistics are split over 8 locks. Reading them is
  the slow side.
- **Statements are counted by shape.** Values are replaced by `?`, so a client
  that does not use parameters still gives one row. The number of shapes is
  bounded.
- **Query texts need the admin role.** They can contain data. Metrics,
  histories and `/metrics` need `read`, and never contain texts or values.
- **A running query is its own context.** This lists and stops queries without
  another allocation per request. Stopping works where the engine checks its
  context, so not in the middle of a commit.
- **History lives in memory:** 5 s for an hour, 1 min for a day. It is lost at
  a restart; Prometheus is the place for longer periods.
- **Each node measures itself.** `?node=ID` forwards a request to that member,
  so the console needs access to one node only.
- **Runtime settings are not saved.** Flags stay the source of truth.
- **No new dependencies.** Prometheus text is written directly. Trace IDs come
  from `traceparent` and go to the log; there is no trace exporter.

## Cost

16 clients, one machine, runs alternated with the version before; median of 5
read and 4 write rounds:

| | Before | After |
|---|---|---|
| Point reads | 91,248/s | 89,777/s (90,932/s with a token) |
| Durable writes | 1,805/s | 1,767/s |

The rounds of one version differ by more than this (reads 85,440–92,481/s before). Recording one statement takes 48–91 ns and does not
allocate.
