// Package buildinfo reports the build identity embedded by the linker.
package buildinfo

import (
	"runtime/debug"
	"strings"
)

var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

// Info is the immutable identity of a sentinel build.
type Info struct {
	Version string
	Commit  string
	Date    string
}

// Current returns linker-supplied build information, falling back to module metadata.
func Current() Info {
	result := Info{Version: version, Commit: commit, Date: date}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return result
	}
	if result.Version == "dev" && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		result.Version = bi.Main.Version
	}
	for _, setting := range bi.Settings {
		switch setting.Key {
		case "vcs.revision":
			if result.Commit == "unknown" {
				result.Commit = setting.Value
			}
		case "vcs.time":
			if result.Date == "unknown" {
				result.Date = setting.Value
			}
		case "vcs.modified":
			if setting.Value == "true" && !strings.HasSuffix(result.Commit, "+dirty") {
				result.Commit += "+dirty"
			}
		}
	}
	return result
}
