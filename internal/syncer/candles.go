package syncer

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/sanjari-dev/geonera-ch-sync/internal/pgclient"
	"github.com/sanjari-dev/geonera-ch-sync/internal/r2key"
)

// all19 is the canonical list of 19 timeframes produced by geonera-ingestion.
// Matches candleparquet.All19 — no w1 (w1 is generated via Materialized View in CH).
var all19 = []string{
	"m1", "m2", "m3", "m4", "m5", "m6",
	"m10", "m12", "m15", "m20", "m30",
	"h1", "h2", "h3", "h4", "h6", "h8", "h12", "d1",
}

// syncCandle loads one day's candle Parquet file from R2 into geonera.candles.
//
// One Parquet file per day contains all 19 timeframes for the given instrument.
// The same overwrite logic as syncTick applies: DELETE then re-INSERT when
// PG updated_at is newer than the existing CH version.
//
// Requires ClickHouse 23.3+ for lightweight DELETE syntax.
func (s *Syncer) syncCandle(ctx context.Context, row pgclient.StateRow) error {
	dayTS := row.Timestamp.UTC().Truncate(24 * time.Hour)
	instUpper := strings.ToUpper(row.Instrument)

	// Check existing load status via 'm1' as the representative timeframe.
	existing, ok, err := s.ch.QueryCandleStatus(ctx, instUpper, dayTS)
	if err != nil {
		return fmt.Errorf("query candles_status: %w", err)
	}
	if ok {
		if !row.UpdatedAt.After(existing.Version) {
			return nil
		}
		// Overwrite: delete all candles for this (instrument, day) before re-inserting.
		if err := s.ch.Exec(ctx, fmt.Sprintf(
			`DELETE FROM %s.candles WHERE instrument = '%s' AND toDate(timestamp) = '%s'`,
			s.cfg.CH.Database, instUpper, dayTS.Format("2006-01-02"),
		)); err != nil {
			return fmt.Errorf("delete old candles: %w", err)
		}
	}

	if !row.IsHoliday {
		fileURL := r2key.CandleURL(s.cfg.R2.Endpoint, s.cfg.R2.Bucket, row.Instrument, row.Timestamp)

		// Candle Parquet columns: timestamp(µs INT64), instrument(String lowercase),
		// timeframe(String lowercase), open/high/low/close/vwap/min_spread/max_spread/avg_spread
		// (INT64 DECIMAL(18,5)), tick_count(INT64), total_bid_volume(INT64), total_ask_volume(INT64).
		//
		// Mappings to CH DDL:
		//   upper(instrument)    → Enum8 UPPERCASE
		//   toUInt32(tick_count) → UInt32 in DDL
		//   total_bid/ask_volume → UInt64 in DDL (INT64 cast is safe via toUInt64)
		if err := s.ch.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s.candles
			    (timestamp, instrument, timeframe,
			     open, high, low, close, vwap,
			     min_spread, max_spread, avg_spread,
			     tick_count, total_bid_volume, total_ask_volume, version)
			SELECT
			    timestamp,
			    upper(instrument)          AS instrument,
			    timeframe,
			    open, high, low, close, vwap,
			    min_spread, max_spread, avg_spread,
			    toUInt32(tick_count)        AS tick_count,
			    toUInt64(total_bid_volume)  AS total_bid_volume,
			    toUInt64(total_ask_volume)  AS total_ask_volume,
			    now64(3)                    AS version
			FROM s3('%s', '%s', '%s', 'Parquet')
			SETTINGS s3_max_single_read_retries = 3`,
			s.cfg.CH.Database,
			fileURL,
			s.cfg.R2.AccessKey,
			s.cfg.R2.SecretKey,
		)); err != nil {
			return fmt.Errorf("insert candles: %w", err)
		}
	}

	// Record one candles_status row per timeframe (batch VALUES insert).
	return s.upsertCandleStatus(ctx, instUpper, dayTS)
}

// upsertCandleStatus inserts all 19 timeframe entries into candles_status in one query.
func (s *Syncer) upsertCandleStatus(ctx context.Context, instUpper string, dayTS time.Time) error {
	dayStr := dayTS.Format("2006-01-02 00:00:00")

	vals := make([]string, len(all19))
	for i, tf := range all19 {
		vals[i] = fmt.Sprintf("('%s','%s','%s','completed',now64(3))", instUpper, tf, dayStr)
	}

	return s.ch.Exec(ctx, fmt.Sprintf(
		`INSERT INTO %s.candles_status (instrument, timeframe, day_timestamp, status, version) VALUES %s`,
		s.cfg.CH.Database,
		strings.Join(vals, ","),
	))
}
