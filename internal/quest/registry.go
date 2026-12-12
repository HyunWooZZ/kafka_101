package quest

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/twmb/franz-go/pkg/sr"

	"kafka101/internal/referee"
	"kafka101/internal/schema"
	"kafka101/internal/sim"
)

// resetSubject deletes every version of subject, so a run starts with no
// schemas registered. Schema IDs are global and survive; that is fine.
func resetSubject(ctx context.Context, subject string) error {
	reg, err := sr.NewClient(sr.URLs(RegistryURL))
	if err != nil {
		return err
	}
	// A permanent delete needs a soft delete first.
	for _, how := range []sr.DeleteHow{sr.SoftDelete, sr.HardDelete} {
		_, err := reg.DeleteSubject(ctx, subject, how)
		var re *sr.ResponseError
		if errors.As(err, &re) && re.StatusCode == http.StatusNotFound {
			continue // nothing (left) to delete
		}
		if err != nil {
			return fmt.Errorf("delete subject %s: %w", subject, err)
		}
	}
	return nil
}

// decoder returns how the referee reads topic in run: nil (JSON), or
// through the registry for avro runs, with avroDecode's counter.
func decoder(ctx context.Context, run *Run, topic string) (referee.Decode, *atomic.Int64, error) {
	if !run.avro() {
		return nil, &atomic.Int64{}, nil
	}
	return avroDecode(ctx, schema.Subject(topic))
}

// avroDecode returns a referee.Decode for Avro records, and a counter of the
// records whose schema is not one of subject's versions (written under
// another subject, or with a schema nobody registered for this topic).
// The subject's versions are read once, after the run.
func avroDecode(ctx context.Context, subject string) (referee.Decode, *atomic.Int64, error) {
	reg, err := sr.NewClient(sr.URLs(RegistryURL))
	if err != nil {
		return nil, nil, err
	}
	ids := map[int]bool{}
	versions, err := reg.Schemas(ctx, subject)
	var re *sr.ResponseError
	if err != nil && !(errors.As(err, &re) && re.StatusCode == http.StatusNotFound) {
		return nil, nil, fmt.Errorf("versions of %s: %w", subject, err)
	}
	for _, v := range versions {
		ids[v.ID] = true
	}
	dec, err := schema.NewDecoder(RegistryURL)
	if err != nil {
		return nil, nil, err
	}
	var foreign atomic.Int64
	decode := func(ctx context.Context, b []byte) (sim.Event, error) {
		ev, err := dec.Decode(ctx, b)
		if err == nil && !ids[int(binary.BigEndian.Uint32(b[1:5]))] {
			foreign.Add(1)
		}
		return ev, err
	}
	return decode, &foreign, nil
}
