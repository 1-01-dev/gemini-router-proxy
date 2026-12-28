package router

import (
	"bytes"
	"encoding/json"
)

// Request features that some models do not support.
const (
	featureTools         = "tools"
	featureMedia         = "media"
	featureJSONSchema    = "json_schema"
	featureCachedContent = "cached_content"
)

func field(object map[string]any, names ...string) (any, bool) {
	for _, name := range names {
		if value, ok := object[name]; ok && value != nil {
			return value, true
		}
	}
	return nil, false
}

func decodeBody(body []byte) (map[string]any, bool) {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var doc map[string]any
	return doc, decoder.Decode(&doc) == nil && doc != nil
}

// eachPart calls fn for every part of every content entry.
func eachPart(doc map[string]any, fn func(part map[string]any)) {
	contents, _ := doc["contents"].([]any)
	for _, content := range contents {
		entry, _ := content.(map[string]any)
		parts, _ := entry["parts"].([]any)
		for _, part := range parts {
			if object, ok := part.(map[string]any); ok {
				fn(object)
			}
		}
	}
}

// dropModelField removes a top-level model name. Clients such as CLIProxyAPI
// repeat the virtual name there, which Google does not know.
func dropModelField(body []byte) []byte {
	if !bytes.Contains(body, []byte(`"model"`)) {
		return body
	}
	var doc map[string]json.RawMessage
	if json.Unmarshal(body, &doc) != nil || doc["model"] == nil {
		return body
	}
	delete(doc, "model")
	stripped, err := json.Marshal(doc)
	if err != nil {
		return body
	}
	return stripped
}

func detectFeatures(doc map[string]any) map[string]bool {
	features := map[string]bool{}
	if tools, ok := field(doc, "tools"); ok {
		if list, isList := tools.([]any); !isList || len(list) > 0 {
			features[featureTools] = true
		}
	}
	if _, ok := field(doc, "cachedContent", "cached_content"); ok {
		features[featureCachedContent] = true
	}
	if value, ok := field(doc, "generationConfig", "generation_config"); ok {
		config, _ := value.(map[string]any)
		if _, ok := field(config, "responseSchema", "response_schema", "responseJsonSchema", "response_json_schema"); ok {
			features[featureJSONSchema] = true
		}
	}
	eachPart(doc, func(part map[string]any) {
		if _, ok := field(part, "inlineData", "inline_data", "fileData", "file_data"); ok {
			features[featureMedia] = true
		}
		if _, ok := field(part, "functionCall", "function_call", "functionResponse", "function_response"); ok {
			features[featureTools] = true
		}
	})
	return features
}

// adaptBody rewrites a request for one model's constraints. The original bytes
// are returned untouched when the model needs no changes.
func adaptBody(model *compiledModel, body []byte) []byte {
	if !model.dropThinking && !model.audioOnly && model.defaultPrompt == "" {
		return body
	}
	doc, ok := decodeBody(body)
	if !ok {
		return body
	}
	if model.dropThinking {
		if value, ok := field(doc, "generationConfig", "generation_config"); ok {
			if config, isObject := value.(map[string]any); isObject {
				delete(config, "thinkingConfig")
				delete(config, "thinking_config")
			}
		}
	}
	contents, _ := doc["contents"].([]any)
	if model.audioOnly {
		delete(doc, "systemInstruction")
		delete(doc, "system_instruction")
		kept := make([]any, 0, len(contents))
		for _, content := range contents {
			entry, _ := content.(map[string]any)
			parts, _ := entry["parts"].([]any)
			media := make([]any, 0, len(parts))
			for _, part := range parts {
				object, _ := part.(map[string]any)
				if _, ok := field(object, "inlineData", "inline_data", "fileData", "file_data"); ok {
					media = append(media, part)
				}
			}
			if len(media) > 0 {
				entry["parts"] = media
				kept = append(kept, entry)
			}
		}
		// Without any audio the original request is left for Google to reject.
		if len(kept) == 0 {
			return body
		}
		doc["contents"] = kept
	} else if model.defaultPrompt != "" && len(contents) > 0 {
		hasText := false
		eachPart(doc, func(part map[string]any) {
			if text, _ := part["text"].(string); text != "" {
				hasText = true
			}
		})
		if entry, isObject := contents[len(contents)-1].(map[string]any); isObject && !hasText {
			parts, _ := entry["parts"].([]any)
			entry["parts"] = append(parts, map[string]any{"text": model.defaultPrompt})
		}
	}
	adapted, err := json.Marshal(doc)
	if err != nil {
		return body
	}
	return adapted
}
