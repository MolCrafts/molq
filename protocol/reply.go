package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// Unmarshal reads one JSON document. Numbers that land in an any stay as they
// were written (json.Number): a float64 changes whole numbers above 2^53, and
// molq passes on data that is not its own, such as the config of a program.
func Unmarshal(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("more than one JSON document")
	}
	return nil
}

// ReadMessage checks one JSON document that a program of the site printed against a
// definition of the contract and reads it into target.
func ReadMessage(message []byte, definition string, target any) error {
	var document any
	if err := json.Unmarshal(message, &document); err != nil {
		return err
	}
	if err := Current().ValidateDocument(document, "#/$defs/"+definition); err != nil {
		return err
	}
	return json.Unmarshal(message, target)
}

// ReadReply reads all that a program of the site printed as its one answer,
// {"result": ...} or {"error": ...}, and checks it against a definition of the
// contract. The result goes into target. failure is the error the program
// reports, with its own outcome; err says why there is no valid answer.
func ReadReply(output []byte, definition string, target any) (failure *Error, err error) {
	var reply struct {
		Result json.RawMessage
		Error  *Error
	}
	if err := ReadMessage(output, definition, &reply); err != nil {
		return nil, err
	}
	if reply.Error != nil {
		return reply.Error, nil
	}
	return nil, json.Unmarshal(reply.Result, target)
}
