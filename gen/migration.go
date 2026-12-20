package gen

import (
	"errors"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/schema"
)

// MigrationSchema describes the generated storage declarations without loading
// the application's Go code. Runtime customizations require the bound registry.
func MigrationSchema(s *schema.Schema, target string) (loom.MigrationSchema, error) {
	if err := s.Validate(); err != nil {
		return loom.MigrationSchema{}, err
	}
	if target == "" {
		target = "postgres"
	}
	if target != "postgres" && target != "sqlite" {
		return loom.MigrationSchema{}, errors.New("unsupported migration target")
	}
	g := generator{s: s, cfg: Config{Target: target}}
	// Apply the same dialect-specific index validation as Generate.
	if _, err := g.tablesSQL(); err != nil {
		return loom.MigrationSchema{}, err
	}
	reg := loom.Registry{Service: s.Service}
	for _, a := range s.Aggregates {
		if a.Table {
			reg.Aggregates = append(reg.Aggregates, &loom.AggregateDef{Name: a.Name})
		}
	}
	for _, t := range g.tablePayloads() {
		def := &loom.TableDef{Name: g.tableName(t.Name), Entity: t.Name, Columns: g.tableColumns(t.State), DDL: g.tableDDL(t.Name, t.State)}
		for _, idx := range t.Indexes {
			def.Indexes = append(def.Indexes, loom.TableIndex{Name: idx.Name, DDL: g.indexDDL(def.Name, idx)})
		}
		reg.Tables = append(reg.Tables, def)
	}
	for _, sr := range s.Series {
		def := &loom.SeriesDef{Table: g.seriesTableName(sr.Name), DDL: g.seriesDDL(sr), Time: sr.Time, Columns: g.tableColumns(sr.State), RetainDays: sr.RetainDays, CompressDays: sr.CompressDays, Rollups: sr.Rollups}
		if sr.RetainDays > 0 {
			def.PartitionDDL = g.seriesDDLForm(sr, true)
		}
		reg.Series = append(reg.Series, def)
	}
	return reg.MigrationSchema(), nil
}
