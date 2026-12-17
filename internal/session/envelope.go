package session

import (
	"encoding/json"
	"errors"
	"strconv"
)

// envelope is the outer part of a Gateway payload. D is a sub-slice of the
// payload: the "d" value byte for byte.
type envelope struct {
	Op     int
	Seq    int64
	HasSeq bool
	T      string
	D      []byte
}

var errSyntax = errors.New("session: malformed payload")

// parseEnvelope reads op, s, t and d from a payload without decoding d.
func parseEnvelope(b []byte) (envelope, error) {
	var env envelope
	err := eachMember(b, func(key, val []byte) error {
		switch string(key) {
		case "op":
			if string(val) == "null" {
				return nil
			}
			n, err := strconv.Atoi(string(val))
			if err != nil {
				return errSyntax
			}
			env.Op = n
		case "s":
			if string(val) == "null" {
				return nil
			}
			n, err := strconv.ParseInt(string(val), 10, 64)
			if err != nil {
				return errSyntax
			}
			env.Seq, env.HasSeq = n, true
		case "t":
			if string(val) == "null" {
				return nil
			}
			s, err := unquote(val)
			if err != nil {
				return err
			}
			env.T = s
		case "d":
			env.D = val
		}
		return nil
	})
	return env, err
}

// routingIDs reads the top-level guild_id, channel_id and id of an event
// payload. Missing or non-numeric values are 0.
func routingIDs(d []byte) (guildID, channelID, id uint64) {
	if len(d) == 0 || d[0] != '{' {
		return
	}
	_ = eachMember(d, func(key, val []byte) error {
		switch string(key) {
		case "guild_id":
			guildID = snowflake(val)
		case "channel_id":
			channelID = snowflake(val)
		case "id":
			id = snowflake(val)
		}
		return nil
	})
	return
}

func snowflake(val []byte) uint64 {
	if len(val) < 3 || val[0] != '"' || val[len(val)-1] != '"' {
		return 0
	}
	n, err := strconv.ParseUint(string(val[1:len(val)-1]), 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func unquote(val []byte) (string, error) {
	if len(val) < 2 || val[0] != '"' {
		return "", errSyntax
	}
	inner := val[1 : len(val)-1]
	for _, c := range inner {
		if c == '\\' {
			var s string
			if err := json.Unmarshal(val, &s); err != nil {
				return "", errSyntax
			}
			return s, nil
		}
	}
	return string(inner), nil
}

// eachMember calls fn for each member of the JSON object in b, with the raw
// key (without quotes; escapes left as they are) and the raw value. Nested
// values are skipped, not parsed.
func eachMember(b []byte, fn func(key, val []byte) error) error {
	i := skipWS(b, 0)
	if i >= len(b) || b[i] != '{' {
		return errSyntax
	}
	i = skipWS(b, i+1)
	if i < len(b) && b[i] == '}' {
		return nil
	}
	for {
		if i >= len(b) || b[i] != '"' {
			return errSyntax
		}
		end, err := skipString(b, i)
		if err != nil {
			return err
		}
		key := b[i+1 : end-1]
		i = skipWS(b, end)
		if i >= len(b) || b[i] != ':' {
			return errSyntax
		}
		i = skipWS(b, i+1)
		vend, err := skipValue(b, i)
		if err != nil {
			return err
		}
		if err := fn(key, b[i:vend]); err != nil {
			return err
		}
		i = skipWS(b, vend)
		if i >= len(b) {
			return errSyntax
		}
		switch b[i] {
		case ',':
			i = skipWS(b, i+1)
		case '}':
			return nil
		default:
			return errSyntax
		}
	}
}

func skipWS(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	return i
}

// skipString returns the index after the string starting at b[i] == '"'.
func skipString(b []byte, i int) (int, error) {
	for j := i + 1; j < len(b); j++ {
		switch b[j] {
		case '\\':
			j++
		case '"':
			return j + 1, nil
		}
	}
	return 0, errSyntax
}

// skipValue returns the index after the value starting at b[i].
func skipValue(b []byte, i int) (int, error) {
	if i >= len(b) {
		return 0, errSyntax
	}
	switch b[i] {
	case '"':
		return skipString(b, i)
	case '{', '[':
		depth := 0
		for j := i; j < len(b); j++ {
			switch b[j] {
			case '"':
				end, err := skipString(b, j)
				if err != nil {
					return 0, err
				}
				j = end - 1
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return j + 1, nil
				}
			}
		}
		return 0, errSyntax
	default:
		j := i
		for j < len(b) {
			c := b[j]
			if c == ',' || c == '}' || c == ']' || c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				break
			}
			j++
		}
		if j == i {
			return 0, errSyntax
		}
		return j, nil
	}
}
