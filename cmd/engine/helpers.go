package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/riferrei/srclient"

	"github.com/siqueiraa/KaflowSQL/pkg/avro"
	"github.com/siqueiraa/KaflowSQL/pkg/config"
	"github.com/siqueiraa/KaflowSQL/pkg/duck"
	"github.com/siqueiraa/KaflowSQL/pkg/pipeline"
	"github.com/siqueiraa/KaflowSQL/pkg/schema"
	"github.com/siqueiraa/KaflowSQL/pkg/state"
)

// loadPipelines loads all pipeline YAML files from the specified directory.
func loadPipelines(dir string) ([]pipeline.Pipeline, error) {
	var pipelines []pipeline.Pipeline

	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || filepath.Ext(path) != ".yaml" {
			return nil
		}

		p, err := pipeline.LoadFromFile(path)
		if err != nil {
			log.Printf("[Engine] Failed to load pipeline from %s: %v", path, err)
			return nil
		}

		pipelines = append(pipelines, p)
		return nil
	})

	return pipelines, err
}

// configurePipelineSettings sets up TTL configuration and dimensions for topics.
func configurePipelineSettings(p *pipeline.Pipeline, plan *pipeline.QueryPlan) (
	ttlByTopic map[string]time.Duration, slowDims []string, fastDims []string) {
	defaultTTL, err := time.ParseDuration(p.State.Events.DefaultTTL)
	if err != nil {
		log.Fatalf("invalid default TTL %q: %v", p.State.Events.DefaultTTL, err)
	}

	ttlByTopic = map[string]time.Duration{}
	slowDims = make([]string, 0) // "dimension" topics
	fastDims = make([]string, 0) // everything else

	for _, topic := range plan.Tables {
		if slices.Contains(p.State.Dimensions, topic) {
			ttlByTopic[topic] = 0 // never expire
			slowDims = append(slowDims, topic)
		} else {
			if raw, ok := p.State.Events.Overrides[topic]; ok {
				d, parseErr := time.ParseDuration(raw)
				if parseErr != nil {
					log.Fatalf("invalid override TTL for %s: %v", topic, parseErr)
				}
				ttlByTopic[topic] = d
			} else {
				ttlByTopic[topic] = defaultTTL
			}
			fastDims = append(fastDims, topic)
		}
	}
	return ttlByTopic, slowDims, fastDims
}

// initializeStateManager creates and initializes the durable state manager.
func initializeStateManager(pipelineName string, cfg *config.AppConfig, ttlByTopic map[string]time.Duration) *state.RocksDBState {
	stateManager, err := state.NewRocksDBState(pipelineName, cfg, ttlByTopic)
	if err != nil {
		log.Fatalf("[Pipeline] Failed to init state: %v", err)
	}

	stats, err := stateManager.StatsByTopic()
	if err != nil {
		log.Printf("[State] Error getting statistics: %v", err)
	} else {
		log.Println("[State] State initialized:")
		for topic, count := range stats {
			log.Printf("[State] Topic: %s | Records: %d", topic, count)
		}
	}
	return stateManager
}

// initializeComponents creates schema manager and DuckDB engine.
func initializeComponents(pipelineName string) (*schema.Manager, *duck.DBEngine) {
	schemaManager := schema.NewSchemaManager()

	duckDir := filepath.Join(os.TempDir(), "kaflowsql", pipelineName, "duckdb")
	if mkdirErr := os.MkdirAll(duckDir, defaultDirMode); mkdirErr != nil {
		log.Fatalf("[DuckDB] Failed to create directory: %v", mkdirErr)
	}

	duckPath := filepath.Join(duckDir, fmt.Sprintf("%s.duckdb", pipelineName))
	duckEngine, err := duck.NewDuckDBEngine(duckPath)
	if err != nil {
		log.Fatalf("[DuckDB] Failed to init DuckDB: %v", err)
	}

	return schemaManager, duckEngine
}

// setupSchemaRegistry configures Avro schema registry if enabled.
func setupSchemaRegistry(ctx context.Context, cfg *config.AppConfig, plan *pipeline.QueryPlan,
	schemaManager *schema.Manager, duckEngine *duck.DBEngine, p *pipeline.Pipeline) *srclient.SchemaRegistryClient {
	var schemaRegistryClient *srclient.SchemaRegistryClient

	if cfg.Kafka.UseAvro {
		schemaRegistryClient = srclient.CreateSchemaRegistryClient(cfg.Kafka.SchemaRegistry)
		for _, topic := range plan.Tables {
			tableSchema, schemaErr := avro.SchemaToTableSchema(topic, schemaRegistryClient)
			if schemaErr != nil {
				log.Fatalf("[Init] Failed to get table schema for topic %s: %v", topic, schemaErr)
			}
			schemaManager.Update(topic, tableSchema)
			if createErr := duckEngine.CreateTableFromSchema(topic, tableSchema); createErr != nil {
				log.Fatalf("[Init] Failed to create table for %s: %v", topic, createErr)
			}
		}
		subject := fmt.Sprintf("%s-value", p.Output.Topic)
		avroJSON, schemaErr := duckEngine.GenerateAvroSchema(ctx, p.Output.Topic, plan.SQL)
		if schemaErr != nil {
			log.Fatalf("[Init] Failed to create avro schema %v", schemaErr)
		}

		regSchema, regErr := avro.CreateSchemaIfNotExists(schemaRegistryClient, subject, avroJSON, srclient.Avro)
		if regErr != nil {
			log.Fatalf("[SchemaRegistry] Failed to register schema for %s: %v", subject, regErr)
		}
		log.Printf("[SchemaRegistry] Subject=%s | ID=%d | Version=%d",
			subject, regSchema.ID(), regSchema.Version())
	}
	return schemaRegistryClient
}
