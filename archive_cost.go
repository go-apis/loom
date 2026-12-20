package loom

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"time"
)

// ArchiveCostModel prices a snapshot over Window. Optional traffic counters are
// measured deltas for that window and selector. Nil denotes missing coverage.
type ArchiveCostModel struct {
	Currency           string        `json:"currency"`
	Window             time.Duration `json:"window_ns"`
	StoragePerGiBMonth float64       `json:"storage_per_gib_month"`
	ReadPer1000        float64       `json:"read_per_1000"`
	WritePer1000       float64       `json:"write_per_1000"`
	RetrievalPerGiB    float64       `json:"retrieval_per_gib"`
	ColdSweep          bool          `json:"cold_sweep"`
	Sampled            bool          `json:"sampled_traffic"`
	ArchiveTraffic
}

// ArchiveTraffic holds counter deltas, or modeled volumes for a cold sweep.
type ArchiveTraffic struct {
	ReadRequests   *uint64 `json:"read_requests"`
	WriteRequests  *uint64 `json:"write_requests"`
	RetrievedBytes *uint64 `json:"retrieved_bytes"`
}

// Validate checks the units, rates and traffic source before querying storage.
func (m ArchiveCostModel) Validate() error {
	if m.ColdSweep && (m.Sampled || m.ArchiveTraffic != (ArchiveTraffic{})) {
		return errors.New("loom: cold sweep and observed traffic are mutually exclusive")
	}
	if m.Window <= 0 || len(m.Currency) != 3 {
		return errors.New("loom: supply a positive window and three uppercase currency letters")
	}
	for _, r := range m.Currency {
		if r < 'A' || r > 'Z' {
			return errors.New("loom: invalid currency code")
		}
	}
	for _, price := range []float64{m.StoragePerGiBMonth, m.ReadPer1000, m.WritePer1000, m.RetrievalPerGiB} {
		if price < 0 || math.IsNaN(price) || math.IsInf(price, 0) {
			return errors.New("loom: prices must be finite and nonnegative")
		}
	}
	return nil
}

// ArchiveCostEstimate covers only object storage and the supplied traffic.
type ArchiveCostEstimate struct {
	Service                string           `json:"service"`
	Namespace              string           `json:"namespace"`
	Aggregate              string           `json:"aggregate"`
	Model                  ArchiveCostModel `json:"model"`
	ReferencedBlocks       int64            `json:"referenced_blocks"`
	MinimumReferencedBytes int64            `json:"minimum_referenced_bytes"`
	Traffic                ArchiveTraffic   `json:"traffic"`
	UnknownEvents          int64            `json:"unknown_events"`
	StorageCost            float64          `json:"estimated_storage_cost"`
	ReadCost               *float64         `json:"estimated_read_cost"`
	WriteCost              *float64         `json:"estimated_write_cost"`
	RetrievalCost          *float64         `json:"estimated_retrieval_cost"`
	TotalCost              *float64         `json:"estimated_total_cost"`
	Assumptions            []string         `json:"assumptions"`
}

// EstimateArchiveCost reads current SQL references in a single statement.
// It never opens the archive store or reads object bodies or event keys.
func (c *Client) EstimateArchiveCost(ctx context.Context, aggregate, namespace string, model ArchiveCostModel) (ArchiveCostEstimate, error) {
	var empty ArchiveCostEstimate
	if err := model.Validate(); err != nil {
		return empty, err
	}
	if aggregate == "" || namespace == "" {
		return empty, errors.New("loom: archive cost requires aggregate and namespace")
	}
	r := ArchiveCostEstimate{
		Service:   c.reg.Service,
		Namespace: namespace,
		Aggregate: aggregate,
		Model:     model,
		Traffic:   model.ArchiveTraffic,
		Assumptions: []string{
			"Current referenced object extents held constant for the window. One GiB is 2^30 bytes and a pricing month is 30 days.",
			"Each digest counts once. Shared blocks may appear in other scopes. Unreferenced objects, trailing bytes, SQL storage and unrecognized references are excluded.",
			"Null means unknown. Sampled counters are priced as observed with no extrapolation. Provider fees, tiers, retries outside the counters and taxes are excluded.",
		},
	}
	// Only retrieve the version, digest and extent (first 41 bytes).
	// Never bring the key or a potentially large local payload into Go.
	rows, err := c.db.Query(ctx, `SELECT coalesce(length(a.packed),0), substr(a.packed,1,41)
 FROM loom_events e LEFT JOIN loom_event_archive a ON a.seq=e.global_seq
 WHERE e.service=$1 AND e.aggregate_type=$2 AND e.namespace=$3 AND e.archive_state=1`, c.reg.Service, aggregate, namespace)
	if err != nil {
		return empty, err
	}
	defer rows.Close()
	referenceSize := int64(binary.Size(archiveRef{}))
	ends := make(map[[32]byte]uint64)
	for rows.Next() {
		var size int64
		var prefix []byte
		if err := rows.Scan(&size, &prefix); err != nil {
			return empty, err
		}
		if len(prefix) > 0 && prefix[0] == 1 && size > archiveHeader {
			continue
		}
		if size != referenceSize || len(prefix) != 41 || prefix[0] != remoteVersion {
			r.UnknownEvents++
			continue
		}
		length := binary.BigEndian.Uint32(prefix[37:])
		end := uint64(binary.BigEndian.Uint32(prefix[33:37])) + uint64(length)
		if length <= archiveSealOverhead+archiveHeader || end > maxBlock {
			r.UnknownEvents++
			continue
		}
		id := [32]byte(prefix[1:33])
		ends[id] = max(ends[id], end)
	}
	if err := rows.Err(); err != nil {
		return empty, err
	}
	r.ReferencedBlocks = int64(len(ends))
	for _, end := range ends {
		if math.MaxInt64-r.MinimumReferencedBytes < int64(end) {
			return empty, errors.New("loom: archive byte count overflow")
		}
		r.MinimumReferencedBytes += int64(end)
	}
	if model.ColdSweep {
		reads, writes, retrieved := uint64(r.ReferencedBlocks), uint64(0), uint64(r.MinimumReferencedBytes)
		r.Traffic = ArchiveTraffic{ReadRequests: &reads, WriteRequests: &writes, RetrievedBytes: &retrieved}
		r.Assumptions = append(r.Assumptions, "One hypothetical cold sweep during the window: one full read per distinct referenced block, minimum known bytes, no writes, cache hits or retries.")
	} else {
		r.Assumptions = append(r.Assumptions, "Observed traffic uses caller-supplied counter deltas for this selector and window.")
	}
	const gib = 1 << 30
	r.StorageCost = (float64(r.MinimumReferencedBytes) / gib * (model.Window.Hours() / 720)) * model.StoragePerGiBMonth
	cost := func(count *uint64, unit, price float64) *float64 {
		if count == nil {
			return nil
		}
		value := float64(*count) / unit * price
		return &value
	}
	r.ReadCost = cost(r.Traffic.ReadRequests, 1000, model.ReadPer1000)
	r.WriteCost = cost(r.Traffic.WriteRequests, 1000, model.WritePer1000)
	r.RetrievalCost = cost(r.Traffic.RetrievedBytes, gib, model.RetrievalPerGiB)
	if r.ReadCost != nil && r.WriteCost != nil && r.RetrievalCost != nil && r.UnknownEvents == 0 && !model.Sampled {
		total := r.StorageCost + *r.ReadCost + *r.WriteCost + *r.RetrievalCost
		r.TotalCost = &total
	}
	for _, value := range []*float64{&r.StorageCost, r.ReadCost, r.WriteCost, r.RetrievalCost, r.TotalCost} {
		if value != nil && math.IsInf(*value, 0) {
			return empty, errors.New("loom: archive cost exceeds representable range")
		}
	}
	return r, nil
}
