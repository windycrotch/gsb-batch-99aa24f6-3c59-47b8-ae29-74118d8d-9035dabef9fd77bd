package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"freud/internal/workflow"
)

const (
	outputsSubdirRel    = ".freud/outputs"
	containerOutputsDir = "/workspace/" + outputsSubdirRel
	envOutputsFileKey   = "FREUD_OUTPUTS_FILE"
	maxTaskOutputsBytes = 64 * 1024
)

func prepareTaskOutputsAttempt(hostWorkspace, taskID string, taskEnv map[string]string) (string, map[string]string, error) {
	outputsDir := filepath.Join(hostWorkspace, ".freud", "outputs")
	if err := os.MkdirAll(outputsDir, 0o755); err != nil {
		return "", nil, fmt.Errorf("create outputs directory %q: %w", outputsDir, err)
	}

	hostOutputsPath := filepath.Join(outputsDir, taskID+".json")
	if err := os.Remove(hostOutputsPath); err != nil && !os.IsNotExist(err) {
		return "", nil, fmt.Errorf("clear previous outputs file %q: %w", hostOutputsPath, err)
	}

	nextEnv := make(map[string]string, len(taskEnv)+1)
	for k, v := range taskEnv {
		nextEnv[k] = v
	}
	nextEnv[envOutputsFileKey] = containerOutputsDir + "/" + taskID + ".json"
	return hostOutputsPath, nextEnv, nil
}

func collectAndValidateTaskOutputs(task workflow.Task, hostWorkspace, hostOutputsPath string) (*workflow.TaskOutputValues, string, error) {
	parsedVars, hasFile, err := readOutputsJSONFile(task.ID, hostOutputsPath)
	if err != nil {
		return nil, "", err
	}

	if !hasFile && len(task.Outputs.Vars) > 0 {
		return nil, "", fmt.Errorf("task %q did not produce declared output %q (expected JSON file at %s)", task.ID, task.Outputs.Vars[0], envOutputsFileKey)
	}

	for _, requiredVar := range task.Outputs.Vars {
		if _, ok := parsedVars[requiredVar]; !ok {
			return nil, "", fmt.Errorf("task %q did not produce declared output %q in %s", task.ID, requiredVar, envOutputsFileKey)
		}
	}

	filesMap := make(map[string]string, len(task.Outputs.Files))
	for alias, declaredPath := range task.Outputs.Files {
		cleanContainerPath, relPath, err := workflow.NormalizeWorkspaceFilePath(declaredPath)
		if err != nil {
			return nil, "", fmt.Errorf("task %q output file %q: %w", task.ID, alias, err)
		}
		hostFilePath := filepath.Join(hostWorkspace, filepath.FromSlash(relPath))
		info, err := os.Stat(hostFilePath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, "", fmt.Errorf("task %q did not produce declared output file %q (%s)", task.ID, alias, cleanContainerPath)
			}
			return nil, "", fmt.Errorf("inspect output file %q (%s) for task %q: %w", alias, cleanContainerPath, task.ID, err)
		}
		if info.IsDir() {
			return nil, "", fmt.Errorf("task %q declared output file %q (%s) is a directory", task.ID, alias, cleanContainerPath)
		}
		filesMap[alias] = cleanContainerPath
	}

	if len(parsedVars) == 0 && len(filesMap) == 0 {
		return nil, "", nil
	}

	out := &workflow.TaskOutputValues{
		Vars:  parsedVars,
		Files: filesMap,
	}
	rawJSON, err := json.Marshal(out)
	if err != nil {
		return nil, "", fmt.Errorf("encode outputs for task %q: %w", task.ID, err)
	}
	return out, string(rawJSON), nil
}

func readOutputsJSONFile(taskID, hostOutputsPath string) (map[string]string, bool, error) {
	info, err := os.Stat(hostOutputsPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("stat outputs file for task %q: %w", taskID, err)
	}
	if info.IsDir() {
		return nil, false, fmt.Errorf("outputs path for task %q is a directory", taskID)
	}
	if info.Size() > maxTaskOutputsBytes {
		return nil, true, fmt.Errorf("task %q outputs file exceeds %d bytes (%d bytes)", taskID, maxTaskOutputsBytes, info.Size())
	}

	data, err := os.ReadFile(hostOutputsPath)
	if err != nil {
		return nil, true, fmt.Errorf("read outputs file for task %q: %w", taskID, err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return map[string]string{}, true, nil
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	var rawMap map[string]any
	if err := dec.Decode(&rawMap); err != nil {
		return nil, true, fmt.Errorf("parse JSON outputs for task %q: %w", taskID, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, true, fmt.Errorf("parse JSON outputs for task %q: unexpected trailing content", taskID)
	}
	if rawMap == nil {
		return nil, true, fmt.Errorf("parse JSON outputs for task %q: expected JSON object", taskID)
	}

	out := make(map[string]string, len(rawMap))
	for k, val := range rawMap {
		cleanKey := strings.TrimSpace(k)
		if cleanKey == "" {
			return nil, true, fmt.Errorf("task %q outputs JSON contains empty key", taskID)
		}
		strVal, err := scalarOutputToString(val)
		if err != nil {
			return nil, true, fmt.Errorf("task %q output %q: %w", taskID, cleanKey, err)
		}
		out[cleanKey] = strVal
	}
	return out, true, nil
}

func scalarOutputToString(val any) (string, error) {
	switch v := val.(type) {
	case string:
		if strings.ContainsRune(v, 0) {
			return "", fmt.Errorf("value must not contain null bytes")
		}
		return v, nil
	case json.Number:
		return v.String(), nil
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), nil
	case bool:
		return strconv.FormatBool(v), nil
	case nil:
		return "", fmt.Errorf("scalar value expected, got null")
	default:
		return "", fmt.Errorf("scalar value expected (string, number, or boolean), got %T", val)
	}
}
