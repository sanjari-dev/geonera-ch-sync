// Package r2key builds Cloudflare R2 object URLs for Parquet files produced
// by geonera-ingestion, following the same path convention as internal/r2/path.go.
package r2key

import (
	"fmt"
	"time"
)

// TickURL returns the full S3-compatible URL for a tick Parquet file.
//
//	{endpoint}/{bucket}/ingestion/dukascopy/ticks/{inst}/{YYYY}/{MM}/ticks-{inst}-{YYYY-MM-DD}-{HH}.parquet
func TickURL(endpoint, bucket, instrument string, ts time.Time) string {
	t := ts.UTC()
	return fmt.Sprintf(
		"%s/%s/ingestion/dukascopy/ticks/%s/%04d/%02d/ticks-%s-%04d-%02d-%02d-%02d.parquet",
		endpoint, bucket,
		instrument, t.Year(), int(t.Month()),
		instrument, t.Year(), int(t.Month()), t.Day(), t.Hour(),
	)
}

// CandleURL returns the full S3-compatible URL for a candle Parquet file.
//
//	{endpoint}/{bucket}/ingestion/dukascopy/candles/{inst}/{YYYY}/candles-{inst}-{YYYY-MM-DD}.parquet
func CandleURL(endpoint, bucket, instrument string, ts time.Time) string {
	t := ts.UTC()
	return fmt.Sprintf(
		"%s/%s/ingestion/dukascopy/candles/%s/%04d/candles-%s-%04d-%02d-%02d.parquet",
		endpoint, bucket,
		instrument, t.Year(),
		instrument, t.Year(), int(t.Month()), t.Day(),
	)
}

// TickFileName returns the basename portion of a tick Parquet path.
func TickFileName(instrument string, ts time.Time) string {
	t := ts.UTC()
	return fmt.Sprintf("ticks-%s-%04d-%02d-%02d-%02d.parquet",
		instrument, t.Year(), int(t.Month()), t.Day(), t.Hour())
}

// CandleFileName returns the basename portion of a candle Parquet path.
func CandleFileName(instrument string, ts time.Time) string {
	t := ts.UTC()
	return fmt.Sprintf("candles-%s-%04d-%02d-%02d.parquet",
		instrument, t.Year(), int(t.Month()), t.Day())
}
