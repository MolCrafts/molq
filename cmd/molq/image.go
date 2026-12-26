package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"

	"github.com/MolCrafts/molq/protocol"
)

const imageUsage = "usage: molq image plan|build CLUSTER --profile JSON [--lock JSON] | molq image resolve CLUSTER REFERENCE"

// imageCommand runs the image program of a Cluster here, where the user is: a
// build reads local files and may take hours, so it is none of serve's calls.
func imageCommand(client *caller, positionals []string, flags map[string][]string) (any, error) {
	if len(positionals) < 2 {
		return nil, protocol.Fail("INVALID_INPUT", imageUsage, nil)
	}
	verb, name := positionals[0], positionals[1]
	request := map[string]any{}
	switch {
	case (verb == "plan" || verb == "build") && len(positionals) == 2 && first(flags["--profile"]) != "":
		for _, key := range []string{"profile", "lock"} {
			text := first(flags["--"+key])
			if text == "" {
				continue
			}
			value, err := readJSON(text)
			if err != nil {
				return nil, err
			}
			if _, ok := value.(map[string]any); !ok {
				return nil, protocol.Fail("INVALID_INPUT", "--"+key+" must be a JSON object", nil)
			}
			request[key] = value
		}
	case verb == "resolve" && len(positionals) == 3:
		request["reference"] = positionals[2]
	default:
		return nil, protocol.Fail("INVALID_INPUT", imageUsage, nil)
	}
	result, err := client.Call("clusters.get", map[string]any{"cluster": name})
	if err != nil {
		return nil, err
	}
	cluster, _ := result.(map[string]any)
	argv, config := protocol.Program(cluster["image"])
	if len(argv) == 0 {
		return nil, protocol.Fail("INVALID_INPUT", "This Cluster names no image program", map[string]any{"cluster": name})
	}
	request["config"] = config
	return runImageProgram(append(argv, verb), request, verb != "plan")
}

func runImageProgram(argv []string, request map[string]any, prepared bool) (any, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	var output bytes.Buffer
	command := exec.Command(argv[0], argv[1:]...)
	command.Stdin, command.Stdout, command.Stderr = bytes.NewReader(body), &output, os.Stderr
	err = command.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return nil, protocol.Fail("IMAGE_BACKEND_UNAVAILABLE", "Cannot start the image program", map[string]any{"command": argv[0], "detail": err.Error()})
	}
	var document any
	if err := json.Unmarshal(output.Bytes(), &document); err != nil {
		return nil, protocol.Fail("IMAGE_BACKEND_UNAVAILABLE", "The image program gave no answer", map[string]any{"command": argv[0], "returncode": command.ProcessState.ExitCode()})
	}
	if err := protocol.Current().ValidateDocument(document, "#/$defs/ImageReply"); err != nil {
		return nil, protocol.Fail("IMAGE_REFERENCE_INVALID", "The image program must name an image by repo@sha256:<digest>", map[string]any{"command": argv[0], "detail": err.Error()})
	}
	var reply struct {
		Result map[string]any  `json:"result"`
		Error  *protocol.Error `json:"error"`
	}
	if err := json.Unmarshal(output.Bytes(), &reply); err != nil {
		return nil, err
	}
	if reply.Error != nil {
		return nil, protocol.FailOutcome(reply.Error.Kind, reply.Error.Message, reply.Error.Outcome, reply.Error.Context)
	}
	if prepared && reply.Result["reference"] == nil {
		return nil, protocol.Fail("IMAGE_REFERENCE_INVALID", "The image program named no image", map[string]any{"command": argv[0]})
	}
	return reply.Result, nil
}
