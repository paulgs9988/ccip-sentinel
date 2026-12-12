package delivery

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Notification is the AlertNotification document from api/openapi.yaml.
type Notification struct {
	Version      int                      `json:"version"`
	Transition   core.IncidentTransition  `json:"transition"`
	TransitionAt string                   `json:"transitionAt"`
	Resolution   *core.IncidentResolution `json:"resolution"`
	Incident     Incident                 `json:"incident"`
	DataSource   core.DataSource          `json:"dataSource"`
}

// Incident is the API representation embedded in a notification.
type Incident struct {
	ID            string                   `json:"id"`
	Kind          core.IncidentKind        `json:"kind"`
	Severity      core.Severity            `json:"severity"`
	Status        string                   `json:"status"`
	Resolution    *core.IncidentResolution `json:"resolution"`
	Title         string                   `json:"title"`
	Summary       string                   `json:"summary"`
	Provenance    core.Provenance          `json:"provenance"`
	DataSource    core.DataSource          `json:"dataSource"`
	ChainSelector *string                  `json:"chainSelector,omitempty"`
	LaneID        *string                  `json:"laneId,omitempty"`
	MessageID     *string                  `json:"messageId,omitempty"`
	OpenedAt      string                   `json:"openedAt"`
	UpdatedAt     string                   `json:"updatedAt"`
	ResolvedAt    *string                  `json:"resolvedAt,omitempty"`
	Evidence      []core.Evidence          `json:"evidence"`
}

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func readIncident(ctx context.Context, db queryRower, id int64) (Incident, error) {
	var incident Incident
	var numericID int64
	var resolution sql.NullString
	var chainSelector sql.NullString
	var laneID sql.NullString
	var messageID []byte
	var openedAt time.Time
	var updatedAt time.Time
	var resolvedAt sql.NullTime
	var evidence json.RawMessage
	err := db.QueryRow(ctx, `
SELECT i.id, i.kind, i.severity, i.status, i.resolution, i.title, i.summary,
       i.provenance, i.data_source, c.selector::text, i.lane_id, i.message_id,
       i.opened_at, i.updated_at, i.resolved_at, i.evidence
FROM incidents AS i
LEFT JOIN chains AS c ON c.chain_id = i.chain_id
WHERE i.id = $1`, id).Scan(
		&numericID, &incident.Kind, &incident.Severity, &incident.Status, &resolution,
		&incident.Title, &incident.Summary, &incident.Provenance, &incident.DataSource,
		&chainSelector, &laneID, &messageID, &openedAt, &updatedAt, &resolvedAt, &evidence,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Incident{}, fmt.Errorf("read incident: not found")
	}
	if err != nil {
		return Incident{}, fmt.Errorf("read incident: %w", err)
	}
	incident.ID = strconv.FormatInt(numericID, 10)
	incident.OpenedAt = formatTime(openedAt)
	incident.UpdatedAt = formatTime(updatedAt)
	if resolution.Valid {
		value := core.IncidentResolution(resolution.String)
		incident.Resolution = &value
	}
	if chainSelector.Valid {
		incident.ChainSelector = &chainSelector.String
	}
	if laneID.Valid {
		incident.LaneID = &laneID.String
	}
	if len(messageID) > 0 {
		if len(messageID) != 32 {
			return Incident{}, fmt.Errorf("read incident: invalid message id")
		}
		value := "0x" + hex.EncodeToString(messageID)
		incident.MessageID = &value
	}
	if resolvedAt.Valid {
		value := formatTime(resolvedAt.Time)
		incident.ResolvedAt = &value
	}
	if err := json.Unmarshal(evidence, &incident.Evidence); err != nil {
		return Incident{}, fmt.Errorf("read incident: invalid evidence")
	}
	if incident.Evidence == nil {
		incident.Evidence = []core.Evidence{}
	}
	return incident, nil
}

func newNotification(event alertEvent, incident Incident) Notification {
	var resolution *core.IncidentResolution
	if event.Transition == core.IncidentResolved {
		resolution = incident.Resolution
	}
	return Notification{
		Version:      1,
		Transition:   event.Transition,
		TransitionAt: formatTime(event.TransitionAt),
		Resolution:   resolution,
		Incident:     incident,
		DataSource:   incident.DataSource,
	}
}

func formatTime(value time.Time) string { return value.UTC().Format(time.RFC3339Nano) }
