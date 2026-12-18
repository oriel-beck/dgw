package shard

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"time"
)

// fingerprint identifies an event across two sessions of one shard, so a
// handover can tell which events of the new session the old one already
// published.
//
//   - Messages: name, message ID and edited_timestamp. The content is left
//     out: it depends on the MESSAGE_CONTENT intent.
//   - Interactions: the interaction ID.
//   - Everything else: a hash of the name and the payload with sorted keys.
//
// Two different events may share a fingerprint (a reaction added, removed
// and added again; an embed update repeating a message's ID and
// edited_timestamp), so handovers count repeats.
func fingerprint(name string, data []byte) string {
	switch name {
	case "MESSAGE_CREATE", "MESSAGE_UPDATE":
		var m struct {
			ID     string           `json:"id"`
			Edited *json.RawMessage `json:"edited_timestamp"`
		}
		if json.Unmarshal(data, &m) == nil && m.ID != "" {
			edited := "null"
			if m.Edited != nil {
				edited = string(*m.Edited)
			}
			return "m:" + name + ":" + m.ID + ":" + edited
		}
	case "INTERACTION_CREATE":
		var i struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(data, &i) == nil && i.ID != "" {
			return "i:" + i.ID
		}
	}
	h := sha256.New()
	h.Write([]byte(name))
	h.Write([]byte{0})
	h.Write(canonical(data))
	return "h:" + string(h.Sum(nil)[:16])
}

// canonical re-encodes JSON with sorted keys and no spacing. Numbers keep
// their exact text. Invalid JSON is returned as is.
func canonical(data []byte) []byte {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return data
	}
	out, err := json.Marshal(v) // map keys are sorted
	if err != nil {
		return data
	}
	return out
}

// fpSet counts fingerprints seen in a time window.
type fpSet struct {
	window time.Duration
	counts map[string]int
	order  []fpEntry // oldest first
}

type fpEntry struct {
	fp     string
	at     time.Time
	target int // the successor shard of a split it belongs to
}

func newFPSet(window time.Duration) *fpSet {
	return &fpSet{window: window, counts: map[string]int{}}
}

// add records one occurrence and forgets those older than the window.
func (s *fpSet) add(fp string, now time.Time) { s.addFor(fp, 0, now) }

// addFor is add for an event belonging to successor shard target.
func (s *fpSet) addFor(fp string, target int, now time.Time) {
	s.counts[fp]++
	s.order = append(s.order, fpEntry{fp, now, target})
	i := 0
	for ; i < len(s.order) && now.Sub(s.order[i].at) > s.window; i++ {
		if fp := s.order[i].fp; s.counts[fp] <= 1 {
			delete(s.counts, fp)
		} else {
			s.counts[fp]--
		}
	}
	if i > 0 {
		s.order = append(s.order[:0], s.order[i:]...)
	}
}
