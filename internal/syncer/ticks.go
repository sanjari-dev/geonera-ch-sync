package syncer

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/sanjari-dev/geonera-ch-sync/internal/pgclient"
	"github.com/sanjari-dev/geonera-ch-sync/internal/r2key"
)

// syncTick loads one tick Parquet file from R2 into geonera.ticks.
//
// Parquet instrument column is lowercase ("eurusd"); ClickHouse Enum8 is UPPERCASE
// ('EURUSD'). The INSERT uses upper(instrument) to bridge the case mismatch.
//
// Overwrite policy: when BROKEN→re-ingested, the same R2 key gets new content.
// We detect this by comparing PG updated_at with ticks_status.last_updated and
// DELETE the old CH rows before re-inserting.
//
// Requires ClickHouse 23.3+ for lightweight DELETE syntax.
func (s *Syncer) syncTick(ctx context.Context, row pgclient.StateRow) error {
	hourTS := row.Timestamp.UTC().Truncate(time.Hour)
	instUpper := strings.ToUpper(row.Instrument)

	// Check if this hour is already loaded in ClickHouse.
	existing, ok, err := s.ch.QueryTickStatus(ctx, instUpper, hourTS)
	if err != nil {
		return fmt.Errorf("query ticks_status: %w", err)
	}
	if ok {
		// Already loaded and PG has not been re-confirmed since → skip.
		if !row.UpdatedAt.After(existing.LastUpdated) {
			return nil
		}
		// Overwrite: PG updated_at is newer → same R2 key was re-written.
		// Delete existing CH rows for this hour before re-inserting.
		if err := s.ch.Exec(ctx, fmt.Sprintf(
			`DELETE FROM %s.ticks WHERE instrument = '%s' AND toStartOfHour(timestamp) = '%s'`,
			s.cfg.CH.Database, instUpper, hourTS.Format("2006-01-02 15:04:05"),
		)); err != nil {
			return fmt.Errorf("delete old ticks: %w", err)
		}
	}

	tickCount := 0
	if !row.IsHoliday {
		fileURL := r2key.TickURL(s.cfg.R2.Endpoint, s.cfg.R2.Bucket, row.Instrument, row.Timestamp)

		// INSERT INTO geonera.ticks SELECT FROM s3(...) — ClickHouse fetches the
		// Parquet from R2 and bulk-inserts. upper(instrument) converts "eurusd"→'EURUSD'
		// to match the Enum8 definition. bid_volume / ask_volume are INT64 in Parquet
		// but UInt32 in the DDL; toUInt32 makes the cast explicit.
		if err := s.ch.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s.ticks (timestamp, instrument, bid, ask, bid_volume, ask_volume, version)
			SELECT
			    timestamp,
			    upper(instrument) AS instrument,
			    bid,
			    ask,
			    toUInt32(bid_volume)  AS bid_volume,
			    toUInt32(ask_volume)  AS ask_volume,
			    now64(3)              AS version
			FROM s3('%s', '%s', '%s', 'Parquet')
			SETTINGS s3_max_single_read_retries = 3`,
			s.cfg.CH.Database,
			fileURL,
			s.cfg.R2.AccessKey,
			s.cfg.R2.SecretKey,
		)); err != nil {
			return fmt.Errorf("insert ticks: %w", err)
		}

		// Count inserted rows for the status record.
		countStr, err := s.ch.QueryRow(ctx, fmt.Sprintf(
			`SELECT count() FROM %s.ticks WHERE instrument = '%s' AND toStartOfHour(timestamp) = '%s' FORMAT TabSeparated`,
			s.cfg.CH.Database, instUpper, hourTS.Format("2006-01-02 15:04:05"),
		))
		if err == nil {
			tickCount, _ = strconv.Atoi(strings.TrimSpace(countStr))
		}
	}

	// Record load result in ticks_status (ReplacingMergeTree deduplicates by last_updated).
	return s.ch.Exec(ctx, fmt.Sprintf(
		`INSERT INTO %s.ticks_status (instrument, hour_timestamp, status, file_name, tick_count, last_updated)
		 VALUES ('%s', '%s', 'completed', '%s', %d, now64(3))`,
		s.cfg.CH.Database,
		instUpper,
		hourTS.Format("2006-01-02 15:04:05"),
		r2key.TickFileName(row.Instrument, row.Timestamp),
		tickCount,
	))
}
