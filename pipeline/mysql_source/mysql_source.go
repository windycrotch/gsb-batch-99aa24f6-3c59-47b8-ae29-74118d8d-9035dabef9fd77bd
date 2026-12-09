package mysql_source

import (
	"context"
	"fmt"
	"sync"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	cdc "github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/gtidutil"
)

// MySQLBinlogSource reads the MySQL binlog through go-mysql canal and pushes
// CDC events onto the pipeline's unbuffered event channel.
type MySQLBinlogSource struct {
	fromGtid *mysql.GTIDSet
	config   *config.MySQLSourceConfig
	canal    *canal.Canal
	eventCh  chan<- cdc.CDCEvent

	// stopCh is shared (channel header is copied by value) between the
	// source value stored in the pipeline and the eventHandler pointer that
	// canal calls. Closing it unblocks an OnRow send when the pipeline is
	// shutting down and the processor has already exited.
	stopCh    chan struct{}
	closeOnce *sync.Once
}

func NewMySQLBinlogSource(config *config.CDCConfig, eventCh chan<- cdc.CDCEvent) (MySQLBinlogSource, error) {
	mys := MySQLBinlogSource{
		fromGtid:  nil,
		config:    &config.Mysql,
		canal:     nil,
		eventCh:   eventCh,
		stopCh:    make(chan struct{}),
		closeOnce: &sync.Once{},
	}

	if err := mys.prepareCanal(); err != nil {
		return mys, err
	}

	return mys, nil
}

func (mys *MySQLBinlogSource) prepareCanal() error {
	conf := canal.NewDefaultConfig()
	conf.Addr = mys.config.Addr
	conf.User = mys.config.User
	conf.Password = mys.config.Pass
	conf.Charset = "utf8"
	conf.Flavor = "mysql"

	conf.ServerID = mys.config.ServerId
	conf.MaxReconnectAttempts = 5
	conf.Dump.ExecutionPath = ""
	conf.Dump.DiscardErr = false
	conf.Dump.SkipMasterData = true

	newCanal, err := canal.NewCanal(conf)
	if err != nil {
		return fmt.Errorf("create canal for %s (%s): %w", mys.config.Name, mys.config.Addr, err)
	}

	mys.canal = newCanal
	mys.canal.SetEventHandler(&eventHandler{source: mys, lastGtid: nil})

	return nil
}

// Init parses the durably persisted checkpoint GTID. An empty state means
// "start from the earliest available binlog".
func (mys *MySQLBinlogSource) Init(lastState string) error {
	mys.fromGtid = nil
	if len(lastState) > 0 {
		gtidSet, err := mysql.ParseGTIDSet("mysql", lastState)
		if err != nil {
			log.Errorf("[%s] failed to parse last state %q: %v", mys.config.Name, lastState, err)
			return err
		}
		mys.fromGtid = &gtidSet
	}
	return nil
}

// Run starts binlog replication and blocks until canal stops (typically via
// Close during pipeline shutdown) or the context is canceled.
func (mys *MySQLBinlogSource) Run(ctx context.Context) error {
	if mys.canal == nil {
		return fmt.Errorf("[%s] canal was not initialized", mys.config.Name)
	}

	masterGTID, err := mys.canal.GetMasterGTIDSet()
	if err != nil {
		return fmt.Errorf("[%s] get master GTID set: %w", mys.config.Name, err)
	}
	log.Debugf("[%s] master GTID=%s", mys.config.Name, masterGTID)

	if mys.fromGtid != nil {
		lastGTID := *mys.fromGtid

		startText, err := gtidutil.ResumeGTIDSet(masterGTID.String(), lastGTID.String())
		if err != nil {
			log.Errorf("[%s] cannot build resume GTID set: %v", mys.config.Name, err)
			return err
		}

		startSet, err := mysql.ParseGTIDSet("mysql", startText)
		if err != nil {
			log.Errorf("[%s] failed to parse calculated start state %q: %v", mys.config.Name, startText, err)
			return err
		}

		log.Infof("[%s] resuming binlog from checkpoint GTID=%s; dump GTID set=%s",
			mys.config.Name, lastGTID, startText)
		return mys.canal.StartFromGTID(startSet)
	}

	log.Infof("[%s] starting binlog reader from the earliest available GTID", mys.config.Name)
	return mys.canal.Run()
}

// Close releases the canal/MySQL connection and signals any blocked event
// delivery to abort. Idempotent and safe for concurrent use.
func (mys *MySQLBinlogSource) Close() {
	mys.closeOnce.Do(func() {
		if mys.stopCh != nil {
			close(mys.stopCh)
		}
		if mys.canal != nil {
			mys.canal.Close()
		}
	})
}

// StopChannel is used by the event handler to abort a blocked channel send
// during pipeline shutdown.
func (mys *MySQLBinlogSource) StopChannel() <-chan struct{} {
	return mys.stopCh
}

func (mys *MySQLBinlogSource) Query(query string) (*mysql.Result, error) {
	return mys.canal.Execute(query)
}
