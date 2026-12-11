package buildinfo

import "github.com/prometheus/client_golang/prometheus"

// Register adds the sentinel_build_info gauge to the registry. Its value is
// always 1; the build identity is carried by the labels.
func Register(reg prometheus.Registerer) error {
	gauge := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sentinel_build_info",
		Help: "Build identity of the running binary. The value is always 1.",
	}, []string{"version", "commit"})
	info := Current()
	gauge.WithLabelValues(info.Version, info.Commit).Set(1)
	return reg.Register(gauge)
}
