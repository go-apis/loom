package loom

import (
	"context"
	"encoding/json"
	"github.com/google/uuid"
)

// Pass a batch as one JSON parameter, not one bind per column per key.
// This keeps the SQL cacheable even for the final, short batch. CROSS JOIN
// keeps the small input on the outside of the composite primary-key lookup.
func sqliteFoldKeys(ctx context.Context, tx Tx, service, entity string, nss []string, ids []uuid.UUID) (Rows, error) {
	keys := make([][2]string, len(ids))
	for i, id := range ids {
		keys[i] = [2]string{nss[i], id.String()}
	}
	data, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	return tx.Query(ctx, `SELECT e.namespace,e.id,e.data,e.updated_at
 FROM json_each($3) k CROSS JOIN loom_entities e
 WHERE e.service=$1 AND e.entity_type=$2 AND e.namespace=k.value->>0 AND e.id=k.value->>1`, service, entity, string(data))
}

func sqliteWriteDocs(ctx context.Context, tx Tx, service, entity string, nss []string, ids []uuid.UUID, docs []string) error {
	rows := make([][3]string, len(ids))
	for i, id := range ids {
		rows[i] = [3]string{nss[i], id.String(), docs[i]}
	}
	data, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	// WHERE true disambiguates ON CONFLICT from a JOIN clause on SQLite.
	_, err = tx.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,data,updated_at)
 SELECT $1,value->>0,$2,value->>1,value->>2,now() FROM json_each($3) WHERE true
 ON CONFLICT(service,namespace,entity_type,id) DO UPDATE SET data=excluded.data,updated_at=excluded.updated_at`, service, entity, string(data))
	return err
}
