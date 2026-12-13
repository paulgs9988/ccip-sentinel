package config

import "go.yaml.in/yaml/v3"

// Effective returns the complete effective file configuration with secret
// values redacted. It extends Redacted with keys added after that legacy
// representation was frozen.
func (c *Config) Effective() []byte {
	base := c.Redacted()
	var document map[string]any
	if err := yaml.Unmarshal(base, &document); err != nil {
		return base
	}
	lifecycle, lifecycleOK := document["lifecycle"].(map[string]any)
	apiConfig, apiOK := document["api"].(map[string]any)
	if !lifecycleOK || !apiOK {
		return base
	}
	lifecycle["enrichRetryBase"] = durationString(c.Lifecycle.EnrichRetryBase)
	apiConfig["commitRootLimit"] = c.API.CommitRootLimit
	body, err := yaml.Marshal(document)
	if err != nil {
		return base
	}
	return annotateEffectiveSecrets(body, c)
}

func annotateEffectiveSecrets(body []byte, config *Config) []byte {
	var document yaml.Node
	if err := yaml.Unmarshal(body, &document); err != nil {
		return body
	}
	states := make(map[string]string)
	addSecretState(states, config.Database.URLEnv, config.Database.URL)
	for i := range config.Chains {
		for j := range config.Chains[i].Providers {
			provider := config.Chains[i].Providers[j]
			addSecretState(states, provider.URLEnv, provider.URL)
		}
	}
	for i := range config.Alert.Channels {
		channel := config.Alert.Channels[i]
		addSecretState(states, channel.URLEnv, channel.URL)
		addSecretState(states, channel.SecretEnv, channel.Secret)
	}
	annotateSecretReferences(&document, states)
	result, err := yaml.Marshal(&document)
	if err != nil {
		return body
	}
	return result
}
