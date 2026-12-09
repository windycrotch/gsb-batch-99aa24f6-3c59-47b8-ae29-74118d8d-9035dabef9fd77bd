// Package gtidutil builds safe binlog resume GTID sets from persisted
// checkpoints and the source's current GTID_EXECUTED.
package gtidutil

import (
	"fmt"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/siddontang/go-log/log"
)

// ResumeGTIDSet builds the GTID set used to resume a binlog dump after a
// restart.
//
// checkpointGTID is the GTID of the last change for which both the downstream
// write and the state-topic write were acknowledged. masterGTIDText is the
// source's current @@GLOBAL.GTID_EXECUTED.
//
// The checkpoint is an *executed* position: for a single server UUID, a
// checkpoint "uuid:18" with master "uuid:1-28" becomes the dump set
// "uuid:1-18". The MySQL dump protocol treats the supplied set as the
// already-applied transactions and streams everything after it. Therefore:
//
//   - the checkpointed transaction is not re-read (no avoidable duplicate),
//   - every transaction after the checkpoint -- including an event whose
//     delivery was in flight when the pipeline stopped -- is re-read, so no
//     unacknowledged change is skipped.
//
// The previous string/regex implementation compared GNOs lexicographically
// ("9" >= "100") and could panic on three-digit GTIDs; this implementation
// parses the GTID sets and compares numeric intervals.
func ResumeGTIDSet(masterGTIDText, checkpointGTID string) (string, error) {
	checkpointGTID = strings.TrimSpace(checkpointGTID)
	masterGTIDText = strings.TrimSpace(masterGTIDText)

	if checkpointGTID == "" {
		return "", fmt.Errorf("empty checkpoint GTID")
	}

	savedSet, err := mysql.ParseMysqlGTIDSet(checkpointGTID)
	if err != nil {
		return "", fmt.Errorf("parse checkpoint GTID %q: %w", checkpointGTID, err)
	}
	savedMySQL, ok := savedSet.(*mysql.MysqlGTIDSet)
	if !ok {
		// MariaDB-style or unknown flavor: hand the checkpoint back verbatim.
		return checkpointGTID, nil
	}

	masterSet, err := mysql.ParseMysqlGTIDSet(masterGTIDText)
	if err != nil {
		// Without the master set we cannot widen the checkpoint to a range;
		// starting from the checkpoint itself is still at-least-once safe.
		log.Warnf("could not parse master GTID %q (%v); resuming from checkpoint verbatim", masterGTIDText, err)
		return checkpointGTID, nil
	}
	masterMySQL, ok := masterSet.(*mysql.MysqlGTIDSet)
	if !ok {
		return checkpointGTID, nil
	}

	parts := make([]string, 0, len(savedMySQL.Sets))
	for uuidText, savedUUIDSet := range savedMySQL.Sets {
		if len(savedUUIDSet.Intervals) == 0 {
			parts = append(parts, savedUUIDSet.String())
			continue
		}

		checkpointGNO := maxIntervalStop(savedUUIDSet.Intervals) - 1 // intervals are [start, stop)

		masterUUIDSet, exists := masterMySQL.Sets[uuidText]
		if !exists || len(masterUUIDSet.Intervals) == 0 {
			// The source has no GTID history for this UUID (e.g. the MySQL
			// data directory was rebuilt). Replaying from the checkpoint is
			// the safe choice: duplicates are acceptable, silently skipping
			// changes is not.
			log.Warnf("master GTID_EXECUTED has no UUID %s; resuming from checkpoint %s", uuidText, checkpointGTID)
			parts = append(parts, savedUUIDSet.String())
			continue
		}

		masterFirstGNO := minIntervalStart(masterUUIDSet.Intervals)
		masterLastGNO := maxIntervalStop(masterUUIDSet.Intervals) - 1

		switch {
		case checkpointGNO < masterFirstGNO:
			// Checkpoint is older than the oldest interval still advertised;
			// use the checkpoint as parsed rather than fabricating a range.
			parts = append(parts, savedUUIDSet.String())
		case checkpointGNO > masterLastGNO:
			// The checkpoint is ahead of what the source reports (GTID reset,
			// wrong source, or a corrupted state topic). Resuming would either
			// error inside the replication library or skip data; fail loudly
			// so an operator can adjust state instead of losing events.
			return "", fmt.Errorf(
				"checkpoint GTID %s (GNO %d) is ahead of source GTID_EXECUTED %s (last GNO %d); "+
					"refusing to resume blindly; adjust the state topic or source configuration",
				checkpointGTID, checkpointGNO, masterGTIDText, masterLastGNO,
			)
		default:
			parts = append(parts, fmt.Sprintf("%s:%d-%d", uuidText, masterFirstGNO, checkpointGNO))
		}
	}

	return strings.Join(parts, ","), nil
}

func minIntervalStart(intervals []mysql.Interval) int64 {
	m := intervals[0].Start
	for _, in := range intervals[1:] {
		if in.Start < m {
			m = in.Start
		}
	}
	return m
}

func maxIntervalStop(intervals []mysql.Interval) int64 {
	m := intervals[0].Stop
	for _, in := range intervals[1:] {
		if in.Stop > m {
			m = in.Stop
		}
	}
	return m
}
