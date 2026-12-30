package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// SeriesAppend is a command that appends rows to their series in the unit
// of work it is dispatched in: the rows commit with the events of the
// commands beside it, or not at all. Like AppendSeries it writes no event,
// and a row whose identity is stored already is left as it is, so sending
// one again adds nothing. A generated policy or process cannot return one:
// a schema does not declare it among the commands a reaction dispatches.
type SeriesAppend struct {
	Namespace string
	// Rows are generated series rows, and may mix series.
	Rows []SeriesRow
}

// SeriesAppendCommand is the name a SeriesAppend is stored under by a timer
// or a batch. No name a schema declares can carry a ':'.
const SeriesAppendCommand = "loom:append_series"

func (*SeriesAppend) LoomCommand() string { return SeriesAppendCommand }

// seriesAppendSpace is the uuid v5 namespace of CommandTarget's ids.
var seriesAppendSpace = uuid.MustParse("0d1c3c0b-7a55-4c0e-8f0e-5a7c6b1f3e92")

// CommandTarget has no stream to name. Its id is that of the rows, so that
// timers and idempotency keys, which go by the target, tell one append from
// another.
func (s *SeriesAppend) CommandTarget() (string, uuid.UUID) {
	raw, err := json.Marshal(s)
	if err != nil {
		return s.Namespace, uuid.Nil // storing or appending it reports why
	}
	return s.Namespace, uuid.NewSHA1(seriesAppendSpace, raw)
}

// Validate refuses an append that names no namespace.
func (s *SeriesAppend) Validate() error {
	if s.Namespace == "" {
		return errors.New("a series append needs a namespace")
	}
	return nil
}

// storedSeriesAppend is a SeriesAppend as JSON: each row beside the name of
// its series, which says what type to read it back into.
type storedSeriesAppend struct {
	Namespace string            `json:"namespace"`
	Rows      []storedSeriesRow `json:"rows"`
}

type storedSeriesRow struct {
	Series string          `json:"series"`
	Row    json.RawMessage `json:"row"`
}

func (s *SeriesAppend) MarshalJSON() ([]byte, error) {
	out := storedSeriesAppend{Namespace: s.Namespace, Rows: make([]storedSeriesRow, len(s.Rows))}
	for i, row := range s.Rows {
		raw, err := json.Marshal(row)
		if err != nil {
			return nil, err
		}
		out.Rows[i] = storedSeriesRow{Series: row.LoomSeries(), Row: raw}
	}
	return json.Marshal(out)
}

func (r *Registry) decodeSeriesAppend(raw []byte) (*SeriesAppend, error) {
	var in storedSeriesAppend
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	out := &SeriesAppend{Namespace: in.Namespace, Rows: make([]SeriesRow, len(in.Rows))}
	for i, stored := range in.Rows {
		def := r.seriesDef(stored.Series)
		if def == nil {
			return nil, fmt.Errorf("loom: unknown series %s", stored.Series)
		}
		out.Rows[i] = def.New()
		if err := json.Unmarshal(stored.Row, out.Rows[i]); err != nil {
			return nil, fmt.Errorf("loom: %s row %d: %w", stored.Series, i, err)
		}
	}
	return out, nil
}

// handleSeriesAppend runs a SeriesAppend in a unit of work.
func (c *Client) handleSeriesAppend(ctx context.Context, tx Tx, cmd *SeriesAppend) error {
	if err := cmd.Validate(); err != nil { // Dispatch checks only what it is passed
		return fmt.Errorf("loom: %s: %w", SeriesAppendCommand, err)
	}
	_, err := c.appendSeries(ctx, tx, cmd.Namespace, cmd.Rows)
	return err
}
