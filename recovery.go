package gopher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hewiefreeman/GopherGameServer/core"
)

// RecoveryFileName is the canonical, atomically-replaced recovery file. Legacy timestamped
// "Gopher Recovery - ... .grf" files are still read for backwards compatibility.
const RecoveryFileName = "GopherRecovery.grf"
const legacyFilePrefix = "Gopher Recovery"

type serverRestore struct {
	R map[string]core.RoomRecoveryState
}

// RecoveryStatus describes the outcome of the last start-up recovery attempt. It is also delivered
// to any callback registered with SetRecoveryCallback so failures stay observable even though the
// server always starts and accepts new connections.
type RecoveryStatus struct {
	Attempted bool     // true when EnableRecovery was on and a recovery was attempted
	Success   bool     // true when a recovery file was fully parsed
	Recovered int      // number of rooms restored
	Errors    []string // every non-fatal problem encountered (bad file, bad room, unwritable dir...)
}

var (
	recoveryStatus   RecoveryStatus
	recoveryStatusMu sync.RWMutex

	recoveryCallback func(RecoveryStatus)
	recoveryCbMu     sync.RWMutex

	// autoSaveMu guards autoSaveCancel/autoSaveDone. The snapshot goroutine captures only its own
	// local context, so it never races on package variables; stopAutoSave waits on the done channel
	// to guarantee the goroutine has exited before another run can start.
	autoSaveMu     sync.Mutex
	autoSaveCancel context.CancelFunc
	autoSaveDone   chan struct{}
)

// SetRecoveryCallback registers a function invoked once after start-up recovery finishes (including
// failure cases). It can only be set before the server starts. This is the observable hook required
// so a corrupt recovery file or an unwritable directory never fails silently.
func SetRecoveryCallback(cb func(RecoveryStatus)) error {
	if lifecycleStarted() {
		return errors.New(ErrorServerRunning)
	}
	recoveryCbMu.Lock()
	recoveryCallback = cb
	recoveryCbMu.Unlock()
	return nil
}

// GetRecoveryStatus returns a copy of the last recovery outcome. A zero value means recovery was
// never attempted (EnableRecovery was off).
func GetRecoveryStatus() RecoveryStatus {
	recoveryStatusMu.RLock()
	defer recoveryStatusMu.RUnlock()
	out := RecoveryStatus{
		Attempted: recoveryStatus.Attempted,
		Success:   recoveryStatus.Success,
		Recovered: recoveryStatus.Recovered,
		Errors:    make([]string, len(recoveryStatus.Errors)),
	}
	copy(out.Errors, recoveryStatus.Errors)
	return out
}

func setRecoveryStatus(st RecoveryStatus) {
	recoveryStatusMu.Lock()
	recoveryStatus = st
	recoveryStatusMu.Unlock()
	recoveryCbMu.RLock()
	cb := recoveryCallback
	recoveryCbMu.RUnlock()
	if cb != nil {
		// Never let a misbehaving callback take the server down.
		func() {
			defer func() { _ = recover() }()
			cb(st)
		}()
	}
}

//////////////////////////////////////////////////////////////////////////////////////////////////////
//   Persistence   ///////////////////////////////////////////////////////////////////////////////////
//////////////////////////////////////////////////////////////////////////////////////////////////////

// saveState snapshots every room (including membership and invite lists) and writes it atomically.
func saveState() {
	fmt.Println("Saving server state...")
	if saveErr := writeState(getState(), settings.RecoveryLocation); saveErr != nil {
		// Persistence failure must never crash the shut-down; it is surfaced via status/logs.
		fmt.Println("Error saving state:", saveErr)
		st := GetRecoveryStatus()
		st.Attempted = true
		st.Errors = append(st.Errors, "save failed: "+saveErr.Error())
		setRecoveryStatus(st)
		return
	}
	fmt.Println("Save state successful")
}

func getState() serverRestore {
	return serverRestore{
		R: core.GetRoomsState(),
	}
}

// writeState marshals the state and atomically swaps it into place: a temp file is written and
// fsynced in the target directory, then renamed over the canonical file. A crash mid-write can
// therefore never leave a truncated/corrupt canonical recovery file behind.
func writeState(stateObj serverRestore, saveFolder string) error {
	if saveFolder == "" {
		return errors.New("recovery location is not configured")
	}
	state, err := json.MarshalIndent(stateObj, "", "  ")
	if err != nil {
		return err
	}
	if dirErr := os.MkdirAll(saveFolder, 0755); dirErr != nil {
		return dirErr
	}
	finalPath := filepath.Join(saveFolder, RecoveryFileName)
	tmpPath := filepath.Join(saveFolder, RecoveryFileName+".tmp")
	if writeErr := ioutil.WriteFile(tmpPath, state, 0644); writeErr != nil {
		return writeErr
	}
	// Best-effort flush of the temp file contents before the rename.
	if f, openErr := os.OpenFile(tmpPath, os.O_RDWR, 0644); openErr == nil {
		_ = f.Sync()
		_ = f.Close()
	}
	if renameErr := os.Rename(tmpPath, finalPath); renameErr != nil {
		_ = os.Remove(tmpPath)
		return renameErr
	}
	return nil
}

//////////////////////////////////////////////////////////////////////////////////////////////////////
//   Recovery   //////////////////////////////////////////////////////////////////////////////////////
//////////////////////////////////////////////////////////////////////////////////////////////////////

// recoverState restores rooms from the newest readable recovery file. Any failure (missing folder,
// unreadable/corrupt file, bad individual room) is recorded in RecoveryStatus and logged, but never
// aborts start-up: the listener still comes up and new connections are accepted.
func recoverState() {
	fmt.Println("Recovering previous state...")
	status := RecoveryStatus{Attempted: true, Errors: []string{}}

	path, findErr := findRecoveryFile(settings.RecoveryLocation)
	if findErr != nil {
		fmt.Println("Error recovering state:", findErr)
		status.Errors = append(status.Errors, findErr.Error())
		setRecoveryStatus(status)
		return
	}

	data, readErr := ioutil.ReadFile(path)
	if readErr != nil {
		fmt.Println("Error recovering state:", readErr)
		status.Errors = append(status.Errors, "read failed: "+readErr.Error())
		setRecoveryStatus(status)
		return
	}

	var recovery serverRestore
	if jsonErr := json.Unmarshal(data, &recovery); jsonErr != nil {
		fmt.Println("Error recovering state:", jsonErr)
		status.Errors = append(status.Errors, "corrupt recovery file: "+jsonErr.Error())
		setRecoveryStatus(status)
		return
	}

	if len(recovery.R) == 0 {
		fmt.Println("No rooms to restore!")
		status.Success = true
		setRecoveryStatus(status)
		return
	}

	roomErrs := core.RestoreRooms(recovery.R)
	status.Recovered = core.RoomCount()
	status.Success = true
	for _, re := range roomErrs {
		msg := re.Error()
		fmt.Println("Recovery warning:", msg)
		status.Errors = append(status.Errors, msg)
	}

	setRecoveryStatus(status)
	if len(roomErrs) > 0 {
		fmt.Printf("State recovery completed with %d warning(s)\n", len(roomErrs))
	} else {
		fmt.Println("State recovery successful")
	}
}

// findRecoveryFile picks the canonical file when present, otherwise the newest legacy timestamped
// file. It returns an explicit error (never a fatal panic) when nothing usable is found.
func findRecoveryFile(folder string) (string, error) {
	if folder == "" {
		return "", errors.New("recovery location is not configured")
	}
	canonical := filepath.Join(folder, RecoveryFileName)
	if info, err := os.Stat(canonical); err == nil && !info.IsDir() {
		return canonical, nil
	}

	files, fileErr := ioutil.ReadDir(folder)
	if fileErr != nil {
		return "", fileErr
	}
	type candidate struct {
		path string
		mod  time.Time
	}
	var candidates []candidate
	for _, f := range files {
		if f.IsDir() {
			continue
		}
		name := f.Name()
		if !strings.HasPrefix(name, legacyFilePrefix) || !strings.HasSuffix(name, ".grf") {
			continue
		}
		candidates = append(candidates, candidate{
			path: filepath.Join(folder, name),
			mod:  f.ModTime(),
		})
	}
	if len(candidates) == 0 {
		return "", errors.New("no recovery file found in '" + folder + "'")
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].mod.After(candidates[j].mod)
	})
	return candidates[0].path, nil
}

//////////////////////////////////////////////////////////////////////////////////////////////////////
//   Periodic background snapshot (survive abnormal exits)   /////////////////////////////////////////
//////////////////////////////////////////////////////////////////////////////////////////////////////

// startAutoSave periodically snapshots room state while the server runs, so an abnormal process
// exit still leaves a recent, valid recovery file. It runs fully off the accept path and can never
// block new connections.
func startAutoSave() {
	if !settings.EnableRecovery {
		return
	}
	interval := settings.RecoveryAutoSaveInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	autoSaveMu.Lock()
	autoSaveCancel = cancel
	autoSaveDone = done
	autoSaveMu.Unlock()

	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				saveState()
			}
		}
	}()
}

// stopAutoSave signals the snapshot goroutine to stop and waits for it to exit, so a later
// Start() cannot race against a goroutine from a previous run.
func stopAutoSave() {
	autoSaveMu.Lock()
	cancel := autoSaveCancel
	done := autoSaveDone
	autoSaveCancel = nil
	autoSaveDone = nil
	autoSaveMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}
