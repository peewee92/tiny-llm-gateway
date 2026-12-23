package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"tiny-llm-gateway/internal/config"
)

const maxBody = 1 << 20

var (
	badRequest       = errors.New("invalid chat request")
	validModel       = regexp.MustCompile(`^[a-zA-Z0-9._:/@-]{1,256}$`)
	validIdempotency = regexp.MustCompile(`^[!-~]{1,128}$`)
)

type payload struct {
	model       string
	stream      bool
	messages    []string
	fingerprint string
}

// Decode once, rejecting duplicate object members even inside nested
// generation options. UseNumber keeps large integer parameters distinct.
func value(d *json.Decoder, depth int) (any, error) {
	if depth > 64 {
		return nil, badRequest
	}
	tok, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch tok {
	case json.Delim('{'):
		m := make(map[string]any)
		for d.More() {
			field, err := d.Token()
			if err != nil {
				return nil, err
			}
			name, ok := field.(string)
			if _, dup := m[name]; !ok || dup || strings.ContainsRune(name, 0) {
				return nil, badRequest
			}
			m[name], err = value(d, depth+1)
			if err != nil {
				return nil, err
			}
		}
		_, err = d.Token()
		return m, err
	case json.Delim('['):
		var a = []any{}
		for d.More() {
			v, err := value(d, depth+1)
			if err != nil {
				return nil, err
			}
			a = append(a, v)
		}
		_, err = d.Token()
		return a, err
	default:
		return tok, nil
	}
}

func parsePayload(raw []byte, mode, scenario string) (payload, error) {
	var p payload
	if !utf8.Valid(raw) {
		return p, badRequest
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	v, err := value(d, 0)
	if err != nil {
		return p, badRequest
	}
	m, ok := v.(map[string]any)
	if _, err = d.Token(); !ok || err != io.EOF {
		return p, badRequest
	}
	p.model, _ = m["model"].(string)
	msgs, _ := m["messages"].([]any)
	if !validModel.MatchString(p.model) || len(msgs) == 0 {
		return p, badRequest
	}
	if stream, exists := m["stream"]; exists {
		p.stream, ok = stream.(bool)
		if !ok {
			return p, badRequest
		}
	}
	for _, v := range msgs {
		msg, _ := v.(map[string]any)
		role, _ := msg["role"].(string)
		if role == "" {
			return p, badRequest
		}
		switch content := msg["content"].(type) {
		case string:
			p.messages = append(p.messages, content)
		case []any:
			if len(content) == 0 {
				return p, badRequest
			}
			var text strings.Builder
			for _, part := range content {
				b, _ := part.(map[string]any)
				s, ok := b["text"].(string)
				if b["type"] != "text" || !ok {
					return p, badRequest
				}
				text.WriteString(s)
			}
			p.messages = append(p.messages, text.String())
		default:
			return p, badRequest
		}
	}
	encoded, err := json.Marshal([]any{mode, scenario, m})
	if err != nil {
		return p, err
	}
	p.fingerprint = config.KeyHash(string(encoded))
	return p, nil
}
