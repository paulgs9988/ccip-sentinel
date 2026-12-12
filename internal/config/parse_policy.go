package config

import (
	"slices"

	"go.yaml.in/yaml/v3"
)

func appendKnownPair(content []*yaml.Node, key, value *yaml.Node, known bool) []*yaml.Node {
	if !known {
		return content
	}
	return append(content, key, value)
}

func orderProblems(problems []Problem) {
	slices.SortStableFunc(problems, func(a, b Problem) int {
		if a.line != b.line {
			if a.line == 0 {
				return 1
			}
			if b.line == 0 {
				return -1
			}
			return a.line - b.line
		}
		return a.order - b.order
	})
}
