# bbolt fork

This is [bbolt](https://github.com/etcd-io/bbolt) v1.4.0 (MIT, see `LICENSE`)
with changes for GoraphDB. It is a package of this module and not a `replace`
in `go.mod`, because `replace` does not apply to programs that import GoraphDB.

The file format is unchanged: a cleanly closed file can be opened by upstream
bbolt 1.4, and the other way round.

## Changes

| Change | Where |
| --- | --- |
| **Page log.** A commit syncs once instead of twice. | `pagelog*.go`, `Options.PageLog`, `Options.PageLogSize`; hooks in `db.go`, `tx.go` |
| **File growth does not wait for readers.** The old memory map stays until its last reader ends. Upstream waits, so a read inside another read can deadlock. | `mapping` in `db.go`, `Tx.mapping` |
| **`Close` rejects new readers while it waits for the open ones.** Upstream lets them block, with the same deadlock. | `db.go` |
| **`Seal` / `Unseal`**, for replacing the file while it is being read. | `db.go` |
| **`PageLogTxids`**, to recognize the last transaction of a closed file. | `pagelog.go` |
| **Reads the file in large blocks before scanning it for free pages** when it opens a file without a stored freelist. | `readAhead` in `db.go` |
| Lookups without callbacks, page checks without allocations, fewer allocations when a page is changed. | `cursor.go`, `internal/common` |

## The page log

A commit writes its pages to the database file without syncing, appends the same
pages and the meta page to the log as one checksummed record, syncs the log, and
then writes the meta page. The log sync is the point where the commit is durable.
A background sync of the database file makes old log segments reusable. Two
segments are used in turn. Large transactions sync the database file directly.

While the log is in use, the meta pages carry version `0x47500002`. Upstream
bbolt and older GoraphDB versions then refuse the file; they would otherwise
ignore the log and read a possibly damaged file. A clean `Close` restores
version 2 and deletes the logs.

`Open` replays the log. It fails with `ErrPageLogMissing` or `ErrPageLogCorrupt`
instead of opening a file whose log is gone or damaged. After a failed sync all
later writes fail with `ErrPageLogFailed` until the file is reopened.

The page log is not used with `NoSync` or `ReadOnly`, nor on systems other than
Linux, macOS and FreeBSD.

## Tests

`pagelog_test.go` simulates a power loss at every file operation, including
during recovery. Upstream's own tests are not copied here. To run them after a
change, copy these sources over a checkout of v1.4.0, rename the import path
back to `go.etcd.io/bbolt`, and run its tests with and without
`Options.PageLog`. `Simulate_*` tests assume that transaction IDs start at 1,
which needs a small change there when the log is on.
