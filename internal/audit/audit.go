// Package audit writes to the append-only audit_log table. Every state change,
// decision, action and click goes through Record, inside the same transaction
// as the change it describes.
package audit

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Entry is one audit_log row.
type Entry struct {
	WatchID      int64 // 0 for events not tied to a watch
	Event        string
	Actor        string // replica ID, "github", a Slack user, ...
	FencingToken int64  // 0 when the actor holds no lease
	Details      map[string]any
}

// Record appends e to the audit log using tx.
func Record(ctx context.Context, tx pgx.Tx, e Entry) error {
	details, err := json.Marshal(e.Details)
	if err != nil {
		return fmt.Errorf("audit details: %w", err)
	}
	if e.Details == nil {
		details = []byte("{}")
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO audit_log (watch_id, event, actor, fencing_token, details)
		 VALUES (NULLIF($1, 0), $2, $3, NULLIF($4, 0), $5)`,
		e.WatchID, e.Event, e.Actor, e.FencingToken, details)
	if err != nil {
		return fmt.Errorf("audit %s: %w", e.Event, err)
	}
	return nil
}
