package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/rasadov/EcommerceAPI/order/config"
	"github.com/rasadov/EcommerceAPI/order/internal"
	"github.com/tinrab/retry"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func main() {
	var repository internal.Repository

	// A synchronous producer is used by the outbox relay: delivery is only
	// acknowledged after the broker confirms the message, which is what makes
	// "mark sent only after publish" safe. It is still safe under concurrency.
	var syncProducer sarama.SyncProducer
	if config.BootstrapServers != "" {
		retry.ForeverSleep(2*time.Second, func(attempt int) error {
			saramaConfig := sarama.NewConfig()
			saramaConfig.Producer.RequiredAcks = sarama.WaitForAll
			saramaConfig.Producer.Return.Successes = true
			saramaConfig.Producer.Return.Errors = true
			saramaConfig.Producer.Idempotent = true
			saramaConfig.Net.MaxOpenRequests = 1
			saramaConfig.Producer.Partitioner = sarama.NewHashPartitioner
			saramaConfig.Version = sarama.DefaultVersion

			p, err := sarama.NewSyncProducer([]string{config.BootstrapServers}, saramaConfig)
			if err != nil {
				log.Printf("failed to create kafka sync producer (attempt %d): %v", attempt, err)
				return err
			}
			syncProducer = p
			return nil
		})
	} else {
		log.Println("KAFKA_BOOTSTRAP_SERVERS not set; order service runs without event publishing")
	}

	// The async producer is retained for the existing ProducerService
	// contract; the order pipeline itself no longer publishes through it.
	var asyncProducer sarama.AsyncProducer
	if syncProducer != nil {
		if ap, ok := syncProducer.(sarama.AsyncProducer); ok {
			asyncProducer = ap
		}
	}

	retry.ForeverSleep(2*time.Second, func(_ int) (err error) {
		db, err := gorm.Open(postgres.Open(config.DatabaseUrl), &gorm.Config{})
		if err != nil {
			log.Println(err)
			return err
		}

		// Tune the pool for concurrent mixed read/write load. Without this,
		// the default unbounded pool can exhaust database connections under
		// the 200-concurrent-request target; explicit bounds keep query
		// latency predictable.
		sqlDB, err := db.DB()
		if err != nil {
			log.Println(err)
			return err
		}
		sqlDB.SetMaxOpenConns(config.DBMaxOpenConns)
		sqlDB.SetMaxIdleConns(config.DBMaxIdleConns)
		if lifetime, parseErr := time.ParseDuration(config.DBConnMaxLife); parseErr == nil {
			sqlDB.SetConnMaxLifetime(lifetime)
		}

		repository, err = internal.NewPostgresRepository(db)
		if err != nil {
			log.Println(err)
		}
		return
	})
	defer repository.Close()

	// Start the transactional outbox relay. Any events already sitting in the
	// outbox from a previous run (including rows stuck in processing) are
	// picked up here — restart recovery without loss or amplification.
	relayCtx, stopRelay := context.WithCancel(context.Background())
	relay := internal.NewOutboxRelay(repository, syncProducer)
	go relay.Start(relayCtx)

	// Graceful shutdown: stop accepting new work, let the relay finish, then
	// close the producer so buffered messages are flushed, and exit explicitly
	// because the gRPC server blocks in Serve on the main goroutine.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("received signal %v, shutting down order service", sig)
		stopRelay()
		relay.Stop()
		if syncProducer != nil {
			if err := syncProducer.Close(); err != nil {
				log.Printf("error closing kafka producer: %v", err)
			}
		}
		repository.Close()
		os.Exit(0)
	}()

	log.Println("Listening on port 8080...")
	service := internal.NewOrderService(repository, asyncProducer)
	log.Fatal(internal.ListenGRPC(service, config.AccountUrl, config.ProductUrl, 8080))
}
