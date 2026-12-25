// Package tsdb is the Watchtower metric storage engine. It is a pure library: it
// must not open network connections or depend on anything under internal/.
//
// A sample is written to the write-ahead log and synced before Append returns, and
// kept in memory in a compressed chunk per series and 2-hour window. When a window
// is over it is written to an immutable segment file and the log is cut. Select
// merges both.
//
// The on-disk formats are described in wal.go and segment.go, the chunk encoding in
// chunk.go, and the reasoning behind them in PLAN.md.
package tsdb
