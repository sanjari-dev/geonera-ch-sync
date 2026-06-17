// Package syncer polls PostgreSQL for new CONFIRMED states and loads the
// corresponding Parquet files from Cloudflare R2 into ClickHouse.
//
// Flow per tick iteration:
//  1. Read the cursor from geonera.sync_cursor (PG updated_at watermark).
//  2. Fetch up to BatchSize CONFIRMED states from PG updated after the cursor.
//  3. For each state: syncTick or syncCandle (insert from R2 via s3() function).
//  4. Persist the new cursor (max updated_at of the batch).
//  5. If the batch was full (caught up), loop immediately; otherwise sleep Interval.
package syncer

import (
	"context"
	"log"
	"time"

	"github.com/sanjari-dev/geonera-ch-sync/internal/chclient"
	"github.com/sanjari-dev/geonera-ch-sync/internal/config"
	"github.com/sanjari-dev/geonera-ch-sync/internal/pgclient"
)

const cursorKey = "pg_updated_at"

// Syncer orchestrates the sync loop.
type Syncer struct {
	cfg *config.Config
	pg  *pgclient.Client
	ch  *chclient.Client
}

func New(cfg *config.Config, pg *pgclient.Client, ch *chclient.Client) *Syncer {
	return &Syncer{cfg: cfg, pg: pg, ch: ch}
}

// Run blocks until ctx is canceled, running the sync loop.
func (s *Syncer) Run(ctx context.Context) {
	cursor, err := s.ch.ReadCursor(ctx, cursorKey)
	if err != nil {
		log.Printf("syncer: read cursor: %v — starting from epoch", err)
		cursor = time.Unix(0, 0).UTC()
	}
	log.Printf("syncer: cursor = %s", cursor.Format(time.RFC3339))

	for {
		newCursor, full := s.runOnce(ctx, cursor)
		if newCursor.After(cursor) {
			if err := s.ch.WriteCursor(ctx, cursorKey, newCursor); err != nil {
				log.Printf("syncer: write cursor: %v", err)
			}
			cursor = newCursor
		}

		if full {
			// Batch was full — more rows likely pending, loop without sleeping.
			select {
			case <-ctx.Done():
				return
			default:
				continue
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(s.cfg.Sync.Interval):
		}
	}
}

// runOnce fetches one batch from PG and processes it.
// Returns (new cursor, whether the batch was full).
func (s *Syncer) runOnce(ctx context.Context, cursor time.Time) (time.Time, bool) {
	states, err := s.pg.FetchConfirmedAfter(ctx, cursor, s.cfg.Sync.BatchSize)
	if err != nil {
		log.Printf("syncer: fetch PG: %v", err)
		return cursor, false
	}
	if len(states) == 0 {
		return cursor, false
	}

	log.Printf("syncer: processing %d states", len(states))

	maxUpdatedAt := cursor
	for _, row := range states {
		var syncErr error
		switch row.JobType {
		case "TICK":
			syncErr = s.syncTick(ctx, row)
		case "CANDLE":
			syncErr = s.syncCandle(ctx, row)
		}
		if syncErr != nil {
			log.Printf("syncer: %s %s %s: %v",
				row.JobType, row.Instrument, row.Timestamp.Format("2006-01-02 15:04"), syncErr)
		}
		if row.UpdatedAt.After(maxUpdatedAt) {
			maxUpdatedAt = row.UpdatedAt
		}
	}

	return maxUpdatedAt, len(states) == s.cfg.Sync.BatchSize
}
