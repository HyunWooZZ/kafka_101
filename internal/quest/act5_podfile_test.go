package quest

import (
	"context"
	"errors"
	"testing"
)

func TestSendFile(t *testing.T) {
	broken := errors.New("pod not found")
	for _, tc := range []struct {
		name    string
		sizes   []string // what wc -c prints, one per try
		err     error
		tries   int
		wantErr bool
	}{
		{name: "arrives", sizes: []string{"5\n"}, tries: 1},
		{name: "wc pads the size", sizes: []string{"    5\n"}, tries: 1},
		{name: "empty at first", sizes: []string{"0\n", "5\n"}, tries: 2},
		{name: "short at first", sizes: []string{"3\n", "", "5\n"}, tries: 3},
		{name: "never whole", sizes: []string{"0\n", "0\n", "0\n"}, tries: 3, wantErr: true},
		{name: "kubectl fails", err: broken, tries: 1, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tries := 0
			err := sendFile(context.Background(), []byte("rules"), 0, func(context.Context) ([]byte, error) {
				tries++
				if tc.err != nil {
					return nil, tc.err
				}
				return []byte(tc.sizes[tries-1]), nil
			})
			if (err != nil) != tc.wantErr || tries != tc.tries {
				t.Errorf("err = %v after %d tries, want error %v after %d", err, tries, tc.wantErr, tc.tries)
			}
			if tc.err != nil && !errors.Is(err, tc.err) {
				t.Errorf("err = %v, want %v", err, tc.err)
			}
		})
	}
}
