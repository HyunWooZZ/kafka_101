// Package ledger records every record the broker acknowledged. It is the
// ground truth the referee compares a learner's output against: anything in
// the ledger but missing downstream was lost, anything seen more often than
// the ledger says was duplicated.
package ledger

import (
	"bufio"
	"encoding/csv"
	"hash/fnv"
	"os"
	"strconv"
	"time"
)

// Kind tells the referee what a correct pipeline should do with the record.
type Kind string

const (
	Normal Kind = "normal"
	Late   Kind = "late"   // valid, arrives after newer events
	Dup    Kind = "dup"    // second copy of an event_id; should be deduplicated
	Poison Kind = "poison" // unparseable; should end up in a DLQ, not in results
)

type Row struct {
	EventID   string
	Key       string
	EventType string
	EventTime time.Time
	Kind      Kind
	Partition int32
	Offset    int64
	ValueHash uint64
}

var header = []string{"event_id", "key", "event_type", "event_time_ms", "kind", "partition", "offset", "value_hash"}

// Writer serializes rows from many producer callbacks through one goroutine.
type Writer struct {
	f    *os.File
	rows chan Row
	done chan error
}

func Open(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := &Writer{f: f, rows: make(chan Row, 65536), done: make(chan error, 1)}
	go w.run()
	return w, nil
}

func (w *Writer) run() {
	bw := bufio.NewWriterSize(w.f, 1<<20)
	cw := csv.NewWriter(bw)
	cw.Write(header)
	flush := time.NewTicker(time.Second)
	defer flush.Stop()
	rec := make([]string, len(header))
	for {
		select {
		case r, ok := <-w.rows:
			if !ok {
				cw.Flush()
				if err := bw.Flush(); err != nil {
					w.done <- err
					return
				}
				w.done <- w.f.Close()
				return
			}
			rec[0] = r.EventID
			rec[1] = r.Key
			rec[2] = r.EventType
			rec[3] = strconv.FormatInt(r.EventTime.UnixMilli(), 10)
			rec[4] = string(r.Kind)
			rec[5] = strconv.FormatInt(int64(r.Partition), 10)
			rec[6] = strconv.FormatInt(r.Offset, 10)
			rec[7] = strconv.FormatUint(r.ValueHash, 16)
			cw.Write(rec)
		case <-flush.C:
			cw.Flush()
			bw.Flush()
		}
	}
}

func (w *Writer) Append(r Row) { w.rows <- r }

// Close drains pending rows and closes the file. Call it only after every
// producer callback has returned.
func (w *Writer) Close() error {
	close(w.rows)
	return <-w.done
}

// Read loads a ledger written by Writer.
func Read(path string) ([]Row, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	recs, err := csv.NewReader(bufio.NewReader(f)).ReadAll()
	if err != nil {
		return nil, err
	}
	rows := make([]Row, 0, len(recs))
	for _, r := range recs[1:] {
		ms, _ := strconv.ParseInt(r[3], 10, 64)
		part, _ := strconv.ParseInt(r[5], 10, 32)
		off, _ := strconv.ParseInt(r[6], 10, 64)
		hash, _ := strconv.ParseUint(r[7], 16, 64)
		rows = append(rows, Row{
			EventID:   r[0],
			Key:       r[1],
			EventType: r[2],
			EventTime: time.UnixMilli(ms),
			Kind:      Kind(r[4]),
			Partition: int32(part),
			Offset:    off,
			ValueHash: hash,
		})
	}
	return rows, nil
}

func Hash(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	return h.Sum64()
}
