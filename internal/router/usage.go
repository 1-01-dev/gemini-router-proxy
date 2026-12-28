package router

import (
	"bytes"
	"encoding/json"
)

type googleUsageMetadata struct {
	PromptTokenCount        int `json:"promptTokenCount"`
	CandidatesTokenCount    int `json:"candidatesTokenCount"`
	TotalTokenCount         int `json:"totalTokenCount"`
	CachedContentTokenCount int `json:"cachedContentTokenCount"`
	ThoughtsTokenCount      int `json:"thoughtsTokenCount"`
}

func usageFromGoogle(u googleUsageMetadata) (*Usage, bool) {
	if u.PromptTokenCount == 0 && u.CandidatesTokenCount == 0 && u.TotalTokenCount == 0 &&
		u.CachedContentTokenCount == 0 && u.ThoughtsTokenCount == 0 {
		return nil, false
	}
	return &Usage{
		PromptTokens:        u.PromptTokenCount,
		CandidatesTokens:    u.CandidatesTokenCount,
		TotalTokens:         u.TotalTokenCount,
		CachedContentTokens: u.CachedContentTokenCount,
		ThoughtsTokens:      u.ThoughtsTokenCount,
	}, true
}

func mergeUsage(dst, src *Usage) *Usage {
	if src == nil {
		return dst
	}
	if dst == nil {
		copied := *src
		return &copied
	}
	if src.PromptTokens != 0 {
		dst.PromptTokens = src.PromptTokens
	}
	if src.CandidatesTokens != 0 {
		dst.CandidatesTokens = src.CandidatesTokens
	}
	if src.TotalTokens != 0 {
		dst.TotalTokens = src.TotalTokens
	}
	if src.CachedContentTokens != 0 {
		dst.CachedContentTokens = src.CachedContentTokens
	}
	if src.ThoughtsTokens != 0 {
		dst.ThoughtsTokens = src.ThoughtsTokens
	}
	return dst
}

func parseUsageFromJSON(body []byte) *Usage {
	if len(body) == 0 {
		return nil
	}
	var doc struct {
		UsageMetadata *googleUsageMetadata `json:"usageMetadata"`
	}
	if errUnmarshal := json.Unmarshal(body, &doc); errUnmarshal != nil || doc.UsageMetadata == nil {
		return nil
	}
	usage, _ := usageFromGoogle(*doc.UsageMetadata)
	return usage
}

// sseUsageParser observes SSE data lines for usageMetadata without buffering or
// altering the raw bytes forwarded to the client.
type sseUsageParser struct {
	buf   []byte
	usage *Usage
}

func (p *sseUsageParser) Feed(chunk []byte) {
	if p == nil || len(chunk) == 0 {
		return
	}
	p.buf = append(p.buf, chunk...)
	for {
		idx := bytes.IndexByte(p.buf, '\n')
		if idx < 0 {
			break
		}
		line := p.buf[:idx]
		p.buf = p.buf[idx+1:]
		p.consumeLine(line)
	}
	if len(p.buf) > 4<<20 {
		// Avoid unbounded growth on malformed non-line-delimited streams.
		p.buf = nil
	}
}

func (p *sseUsageParser) Finish() {
	if p == nil || len(p.buf) == 0 {
		return
	}
	p.consumeLine(p.buf)
	p.buf = nil
}

func (p *sseUsageParser) consumeLine(line []byte) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 || !bytes.HasPrefix(line, []byte("data:")) {
		return
	}
	data := bytes.TrimSpace(line[len("data:"):])
	if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
		return
	}
	p.UsageFromData(data)
}

func (p *sseUsageParser) UsageFromData(data []byte) {
	if !bytes.Contains(data, []byte("usageMetadata")) {
		return
	}
	var doc struct {
		UsageMetadata *googleUsageMetadata `json:"usageMetadata"`
	}
	if errUnmarshal := json.Unmarshal(data, &doc); errUnmarshal != nil || doc.UsageMetadata == nil {
		return
	}
	usage, _ := usageFromGoogle(*doc.UsageMetadata)
	if usage != nil {
		p.usage = mergeUsage(p.usage, usage)
	}
}

func (p *sseUsageParser) Usage() *Usage {
	if p == nil || p.usage == nil {
		return nil
	}
	copied := *p.usage
	return &copied
}
