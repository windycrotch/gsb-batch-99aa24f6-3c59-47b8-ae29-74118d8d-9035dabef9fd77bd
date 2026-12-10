package engine

import (
	"database/sql"
	"log"

	"github.com/riferrei/srclient"

	"github.com/siqueiraa/KaflowSQL/pkg/avro"
	"github.com/siqueiraa/KaflowSQL/pkg/kafka"
	"github.com/siqueiraa/KaflowSQL/pkg/pipeline"
)

// PublishRowsToKafka is the legacy DuckDB-result publisher retained for
// compatibility with the pre-rework engine surface. The reliable streaming
// path publishes join.Result records directly through join.Sink (with
// deterministic IDs and the WAL outbox); this helper is not on that path.
func PublishRowsToKafka(rows *sql.Rows, out pipeline.OutputConfig,
	prod *kafka.Producer, sr *srclient.SchemaRegistryClient) (int, error) {

	cols, _ := rows.Columns()
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var batch []map[string]any
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			continue
		}
		rec := make(map[string]any, len(cols))
		for i, c := range cols {
			rec[c] = vals[i]
		}
		payload, err := avro.NormalizeForAvroWithSchema(out.Topic, rec, sr)
		if err != nil {
			log.Printf("[Engine] legacy publish normalize failed: %v", err)
			continue
		}
		if _, ok := payload[out.Key]; !ok {
			payload[out.Key] = rec[out.Key]
		}
		batch = append(batch, payload)
	}
	if len(batch) == 0 {
		return 0, nil
	}
	return len(batch), prod.PublishBatch(out.Topic, batch, out.Key)
}
