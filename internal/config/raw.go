package config

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

type duration time.Duration

func (d *duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return fmt.Errorf("line %d: duration must be a string", node.Line)
	}
	v, err := time.ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("line %d: invalid duration %q", node.Line, node.Value)
	}
	*d = duration(v)
	return nil
}

func durationOr(v *duration, fallback time.Duration) time.Duration {
	if v == nil {
		return fallback
	}
	return time.Duration(*v)
}

type rawConfig struct {
	Database    rawDatabase    `yaml:"database"`
	HTTP        rawHTTP        `yaml:"http"`
	Log         rawLog         `yaml:"log"`
	Chains      []rawChain     `yaml:"chains"`
	RPC         rawRPC         `yaml:"rpc"`
	Chain       rawChainParams `yaml:"chain"`
	Ingest      rawIngest      `yaml:"ingest"`
	Coord       rawCoord       `yaml:"coord"`
	Maintenance rawMaintenance `yaml:"maintenance"`
	Registry    rawRegistry    `yaml:"registry"`
	Lifecycle   rawLifecycle   `yaml:"lifecycle"`
	Alert       rawAlert       `yaml:"alert"`
	API         rawAPI         `yaml:"api"`
}

type rawDatabase struct {
	URL      *string `yaml:"url"`
	URLEnv   *string `yaml:"urlEnv"`
	MaxConns *int    `yaml:"maxConns"`
}

type rawHTTP struct {
	Listen      *string  `yaml:"listen"`
	StaticDir   *string  `yaml:"staticDir"`
	CORSOrigins []string `yaml:"corsOrigins"`
}

type rawLog struct {
	Level  *string `yaml:"level"`
	Format *string `yaml:"format"`
}

type rawRPC struct {
	Timeout                *duration `yaml:"timeout"`
	MaxAttempts            *int      `yaml:"maxAttempts"`
	BaseBackoff            *duration `yaml:"baseBackoff"`
	MaxBackoff             *duration `yaml:"maxBackoff"`
	MaxRetryAfter          *duration `yaml:"maxRetryAfter"`
	RatePerSecond          *float64  `yaml:"ratePerSecond"`
	Burst                  *int      `yaml:"burst"`
	MaxConcurrency         *int      `yaml:"maxConcurrency"`
	FailureThreshold       *int      `yaml:"failureThreshold"`
	OpenFor                *duration `yaml:"openFor"`
	MaxOpenFor             *duration `yaml:"maxOpenFor"`
	MaxHeadLag             *duration `yaml:"maxHeadLag"`
	ProbeInterval          *duration `yaml:"probeInterval"`
	MaxBatch               *int      `yaml:"maxBatch"`
	MaxRange               *uint64   `yaml:"maxRange"`
	MethodFailureThreshold *int      `yaml:"methodFailureThreshold"`
	MethodCooldown         *duration `yaml:"methodCooldown"`
	MaxMethodCooldown      *duration `yaml:"maxMethodCooldown"`
	HistoryFloorSlack      *uint64   `yaml:"historyFloorSlack"`
	MaxResponseBytes       *int64    `yaml:"maxResponseBytes"`
	StatusWindow           *duration `yaml:"statusWindow"`
}

type rawChainParams struct {
	WalkBatchSize *int `yaml:"walkBatchSize"`
}

type rawIngest struct {
	InitialSpan         *uint64   `yaml:"initialSpan"`
	MaxSpan             *uint64   `yaml:"maxSpan"`
	MaxLogsPerBatch     *int      `yaml:"maxLogsPerBatch"`
	SpanMemory          *duration `yaml:"spanMemory"`
	BackfillWorkers     *int      `yaml:"backfillWorkers"`
	BackfillSegment     *uint64   `yaml:"backfillSegment"`
	StaleObservations   *int      `yaml:"staleObservations"`
	PoisonAttempts      *int      `yaml:"poisonAttempts"`
	HaltedRetryInterval *duration `yaml:"haltedRetryInterval"`
	DegradedAfter       *duration `yaml:"degradedAfter"`
	ReconcileInterval   *duration `yaml:"reconcileInterval"`
}

type rawCoord struct {
	LeaseTTL           *duration `yaml:"leaseTTL"`
	StandbyInterval    *duration `yaml:"standbyInterval"`
	TxStatementTimeout *duration `yaml:"txStatementTimeout"`
	OutboxVisibility   *duration `yaml:"outboxVisibility"`
	DeliveryTimeout    *duration `yaml:"deliveryTimeout"`
	OutboxMaxAttempts  *int      `yaml:"outboxMaxAttempts"`
}

type rawMaintenance struct {
	OutboxRetention       *duration `yaml:"outboxRetention"`
	ReconcileRunRetention *duration `yaml:"reconcileRunRetention"`
	OrphanedLogRetention  *duration `yaml:"orphanedLogRetention"`
	RetentionBatch        *int      `yaml:"retentionBatch"`
}

type rawRegistry struct {
	RefreshInterval *duration `yaml:"refreshInterval"`
	StatusInterval  *duration `yaml:"statusInterval"`
}

type rawLifecycle struct {
	MaxObservationGap *duration `yaml:"maxObservationGap"`
	AdvanceBatch      *int      `yaml:"advanceBatch"`
	MaxRootSpan       *uint64   `yaml:"maxRootSpan"`
	EnrichAttempts    *int      `yaml:"enrichAttempts"`
}

type rawAlert struct {
	EvaluateInterval      *duration          `yaml:"evaluateInterval"`
	DelayedAfter          *duration          `yaml:"delayedAfter"`
	StalledAfter          *duration          `yaml:"stalledAfter"`
	DelayedLookback       *duration          `yaml:"delayedLookback"`
	FailedAfter           *duration          `yaml:"failedAfter"`
	FailedLookback        *duration          `yaml:"failedLookback"`
	CommitExecutionBudget *duration          `yaml:"commitExecutionBudget"`
	CommitLookback        *duration          `yaml:"commitLookback"`
	EvidenceLimit         *int               `yaml:"evidenceLimit"`
	ScanLimit             *int               `yaml:"scanLimit"`
	Lanes                 []rawLane          `yaml:"lanes"`
	Rules                 map[string]rawRule `yaml:"rules"`
	Channels              []rawChannel       `yaml:"channels"`
}

type rawAPI struct {
	QueryTimeout     *duration `yaml:"queryTimeout"`
	FlagScanLimit    *int      `yaml:"flagScanLimit"`
	StreamCoalesce   *duration `yaml:"streamCoalesce"`
	StreamMaxClients *int      `yaml:"streamMaxClients"`
}

type rawChain struct {
	Preset             *string            `yaml:"preset"`
	Name               *string            `yaml:"name"`
	ChainID            *uint64            `yaml:"chainId"`
	Selector           *string            `yaml:"selector"`
	DisplayName        *string            `yaml:"displayName"`
	NetworkType        *string            `yaml:"networkType"`
	DataSource         *string            `yaml:"dataSource"`
	Finality           *rawFinality       `yaml:"finality"`
	Router             *string            `yaml:"router"`
	PollInterval       *duration          `yaml:"pollInterval"`
	LiveLagBlocks      *uint64            `yaml:"liveLagBlocks"`
	HeadStallAfter     *duration          `yaml:"headStallAfter"`
	ExpectedFinality   *duration          `yaml:"expectedFinality"`
	FinalityStallAfter *duration          `yaml:"finalityStallAfter"`
	Start              *rawStart          `yaml:"start"`
	RemoteSelectors    []string           `yaml:"remoteSelectors"`
	ExtraContracts     []rawExtraContract `yaml:"extraContracts"`
	Providers          []rawProvider      `yaml:"providers"`
}

type rawFinality struct {
	Mode      *string `yaml:"mode"`
	Depth     *uint64 `yaml:"depth"`
	TagOffset *uint64 `yaml:"tagOffset"`
	SafeTag   *bool   `yaml:"safeTag"`
}

type rawStart struct {
	Finalized bool
	Block     *uint64
	HeadMinus *uint64
}

func (s *rawStart) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode && node.Value == "finalized" {
		s.Finalized = true
		return nil
	}
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("must be finalized, {block: N}, or {headMinus: N}")
	}
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		var n uint64
		if err := value.Decode(&n); err != nil {
			return err
		}
		switch key.Value {
		case "block":
			s.Block = &n
		case "headMinus":
			s.HeadMinus = &n
		default:
			return fmt.Errorf("unknown key %q", key.Value)
		}
	}
	return nil
}

type rawExtraContract struct {
	Address        *string `yaml:"address"`
	Role           *string `yaml:"role"`
	Family         *string `yaml:"family"`
	RemoteSelector *string `yaml:"remoteSelector"`
}

type rawProvider struct {
	Name             *string   `yaml:"name"`
	URL              *string   `yaml:"url"`
	URLEnv           *string   `yaml:"urlEnv"`
	Optional         *bool     `yaml:"optional"`
	HideHost         *bool     `yaml:"hideHost"`
	Timeout          *duration `yaml:"timeout"`
	RatePerSecond    *float64  `yaml:"ratePerSecond"`
	Burst            *int      `yaml:"burst"`
	MaxConcurrency   *int      `yaml:"maxConcurrency"`
	MaxBatch         *int      `yaml:"maxBatch"`
	MaxRange         *uint64   `yaml:"maxRange"`
	MaxResponseBytes *int64    `yaml:"maxResponseBytes"`
}

type rawLane struct {
	Source       *string   `yaml:"source"`
	Dest         *string   `yaml:"dest"`
	DelayedAfter *duration `yaml:"delayedAfter"`
	StalledAfter *duration `yaml:"stalledAfter"`
}

type rawRule struct {
	Enabled *bool `yaml:"enabled"`
}

type rawChannel struct {
	Name        *string  `yaml:"name"`
	Type        *string  `yaml:"type"`
	MinSeverity *string  `yaml:"minSeverity"`
	Kinds       []string `yaml:"kinds"`
	DataSources []string `yaml:"dataSources"`
	URLEnv      *string  `yaml:"urlEnv"`
	SecretEnv   *string  `yaml:"secretEnv"`
}

type sourceLocations map[string]int

func checkShape(node *yaml.Node, typ reflect.Type, path string, locations sourceLocations, errs *errorList) {
	if node.Kind == yaml.AliasNode {
		checkShape(node.Alias, typ, path, locations, errs)
		return
	}
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ == reflect.TypeFor[rawStart]() {
		checkStartShape(node, path, locations, errs)
		return
	}
	if typ == reflect.TypeFor[duration]() {
		if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
			errs.add(path, node.Line, "duration must be a string")
		} else if _, err := time.ParseDuration(node.Value); err != nil {
			errs.add(path, node.Line, fmt.Sprintf("invalid duration %q", node.Value))
		}
		return
	}
	switch typ.Kind() { //nolint:exhaustive // Scalars intentionally fall through to yaml.Node.Decode.
	case reflect.Struct:
		if node.Kind != yaml.MappingNode {
			errs.add(path, node.Line, "must be a mapping")
			return
		}
		fields := make(map[string]reflect.Type, typ.NumField())
		for i := range typ.NumField() {
			field := typ.Field(i)
			fields[strings.Split(field.Tag.Get("yaml"), ",")[0]] = field.Type
		}
		seen := make(map[string]bool)
		for i := 0; i < len(node.Content); i += 2 {
			key, value := node.Content[i], node.Content[i+1]
			child := joinPath(path, key.Value)
			locations[child] = key.Line
			fieldType, ok := fields[key.Value]
			if seen[key.Value] {
				errs.add(child, key.Line, "duplicate key")
			}
			seen[key.Value] = true
			if !ok {
				errs.add(child, key.Line, "unknown key")
				continue
			}
			checkShape(value, fieldType, child, locations, errs)
		}
	case reflect.Slice:
		if node.Kind != yaml.SequenceNode {
			errs.add(path, node.Line, "must be a sequence")
			return
		}
		for i, childNode := range node.Content {
			child := path + "[" + strconv.Itoa(i) + "]"
			locations[child] = childNode.Line
			checkShape(childNode, typ.Elem(), child, locations, errs)
		}
	case reflect.Map:
		if node.Kind != yaml.MappingNode {
			errs.add(path, node.Line, "must be a mapping")
			return
		}
		seen := make(map[string]bool)
		for i := 0; i < len(node.Content); i += 2 {
			key, value := node.Content[i], node.Content[i+1]
			child := joinPath(path, key.Value)
			locations[child] = key.Line
			if seen[key.Value] {
				errs.add(child, key.Line, "duplicate key")
			}
			seen[key.Value] = true
			checkShape(value, typ.Elem(), child, locations, errs)
		}
	default:
		checkScalarType(node, typ, path, errs)
	}
}

func checkScalarType(node *yaml.Node, typ reflect.Type, path string, errs *errorList) {
	if node.Kind != yaml.ScalarNode {
		return
	}
	valid := false
	switch typ.Kind() { //nolint:exhaustive // Only file-format scalar kinds reach this helper.
	case reflect.String:
		valid = node.Tag == "!!str"
	case reflect.Bool:
		valid = node.Tag == "!!bool"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		valid = node.Tag == "!!int"
	case reflect.Float32, reflect.Float64:
		valid = node.Tag == "!!int" || node.Tag == "!!float"
	}
	if !valid {
		errs.add(path, node.Line, "has the wrong YAML type")
	}
}

func checkStartShape(node *yaml.Node, path string, locations sourceLocations, errs *errorList) {
	if node.Kind == yaml.ScalarNode {
		if node.Tag != "!!str" || node.Value != "finalized" {
			errs.add(path, node.Line, "must be finalized, {block: N}, or {headMinus: N}")
		}
		return
	}
	if node.Kind != yaml.MappingNode {
		errs.add(path, node.Line, "must be finalized, {block: N}, or {headMinus: N}")
		return
	}
	seen := map[string]bool{}
	for i := 0; i < len(node.Content); i += 2 {
		key := node.Content[i]
		child := joinPath(path, key.Value)
		locations[child] = key.Line
		if seen[key.Value] {
			errs.add(child, key.Line, "duplicate key")
		}
		seen[key.Value] = true
		if key.Value != "block" && key.Value != "headMinus" {
			errs.add(child, key.Line, "unknown key")
		}
	}
}

func joinPath(parent, key string) string {
	if parent == "" {
		return key
	}
	return parent + "." + key
}
