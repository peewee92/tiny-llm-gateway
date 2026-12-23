package upstream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"time"
)

const maxEvent = 256 << 10

// Stream sends complete SSE data events, but leaves [DONE] to the caller so
// the request can be settled before declaring success to the client.
func (p *Client) Stream(parent context.Context, raw []byte, emit func([]byte) error) (*Usage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	opts := map[string]json.RawMessage{}
	if input := fields["stream_options"]; len(input) > 0 {
		if err := json.Unmarshal(input, &opts); err != nil {
			return nil, err
		}
		if opts == nil {
			opts = map[string]json.RawMessage{}
		}
	}
	opts["include_usage"] = json.RawMessage("true")
	fields["stream_options"], _ = json.Marshal(opts)
	body, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	resp, err := p.open(ctx, body, "text/event-stream")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	ct, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || ct != "text/event-stream" {
		return nil, errors.New("invalid upstream stream content type")
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 4096), maxEvent)
	var usage *Usage
	started := false
	for {
		wait := 60 * time.Second
		if !started {
			wait = p.headerWait
		}
		expired := make(chan struct{})
		timer := time.AfterFunc(wait, func() { cancel(); close(expired) })
		data, err := readEvent(scanner)
		if !timer.Stop() {
			<-expired
			return nil, context.DeadlineExceeded
		}
		if err != nil {
			return nil, err
		}
		if bytes.Equal(data, []byte("[DONE]")) {
			if !started {
				return nil, errors.New("upstream stream contained no chunks")
			}
			return usage, nil
		}
		var chunk struct {
			Choices json.RawMessage
			Usage   *struct {
				Prompt     *int64 `json:"prompt_tokens"`
				Completion *int64 `json:"completion_tokens"`
			}
		}
		if err := json.Unmarshal(data, &chunk); err != nil || len(chunk.Choices) == 0 || chunk.Choices[0] != '[' {
			return nil, errors.New("invalid upstream stream chunk")
		}
		if u := chunk.Usage; u != nil && u.Prompt != nil && u.Completion != nil && *u.Prompt >= 0 && *u.Completion >= 0 {
			usage = &Usage{Prompt: *u.Prompt, Completion: *u.Completion}
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, data); err != nil {
			return nil, err
		}
		if err := emit(compact.Bytes()); err != nil {
			return nil, err
		}
		started = true
	}
}

// Ignore comments and non-data fields; bound both the line and assembled event.
func readEvent(scanner *bufio.Scanner) ([]byte, error) {
	var data []byte
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			if len(data) > 0 {
				return data[:len(data)-1], nil
			}
			continue
		}
		if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			if len(data)+len(value)+1 > maxEvent {
				return nil, errors.New("upstream event too large")
			}
			data = append(data, bytes.TrimPrefix(value, []byte(" "))...)
			data = append(data, '\n')
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return nil, io.ErrUnexpectedEOF
}
