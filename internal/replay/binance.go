// Package replay reads historical market data so it can be replayed through
// GoTrade. The Binance source uses the free public trade archives at
// https://data.binance.vision (no account or API key needed).
package replay

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const binanceBase = "https://data.binance.vision/data/spot/daily/aggTrades"

// Trade is one aggregated trade from the Binance tape: all fills of a single
// taker order against a single price level.
type Trade struct {
	AggID      int64
	Price      float64
	Qty        float64
	Time       time.Time
	BuyerMaker bool // true: the buyer's order was resting, so the taker sold
}

// FileName is the archive name for a symbol and UTC day.
func FileName(symbol string, day time.Time) string {
	return fmt.Sprintf("%s-aggTrades-%s.zip", strings.ToUpper(symbol), day.Format(time.DateOnly))
}

// Download fetches the day's aggTrades archive into dir, verifying it against
// Binance's published SHA-256 checksum. A verified file already in dir is
// reused. It returns the local path.
func Download(ctx context.Context, client *http.Client, symbol string, day time.Time, dir string) (string, error) {
	name := FileName(symbol, day)
	url := fmt.Sprintf("%s/%s/%s", binanceBase, strings.ToUpper(symbol), name)
	dst := filepath.Join(dir, name)

	want, err := fetchChecksum(ctx, client, url+".CHECKSUM")
	if err != nil {
		return "", err
	}
	if got, err := fileSHA256(dst); err == nil && got == want {
		return dst, nil
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s: %s", name, resp.Status)
	}
	tmp, err := os.CreateTemp(dir, name+".part-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, h), resp.Body); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return "", fmt.Errorf("checksum mismatch for %s: got %s, want %s", name, got, want)
	}
	return dst, os.Rename(tmp.Name(), dst)
}

// Available reports whether Binance has published the archive for a day.
func Available(ctx context.Context, client *http.Client, symbol string, day time.Time) bool {
	_, err := fetchChecksum(ctx, client, fmt.Sprintf("%s/%s/%s.CHECKSUM", binanceBase, strings.ToUpper(symbol), FileName(symbol, day)))
	return err == nil
}

func fetchChecksum(ctx context.Context, client *http.Client, url string) (string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("checksum %s: %s", filepath.Base(url), resp.Status)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1024))
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(b))
	if len(fields) == 0 || len(fields[0]) != 64 {
		return "", fmt.Errorf("malformed checksum file %s", filepath.Base(url))
	}
	return strings.ToLower(fields[0]), nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Reader streams trades from a downloaded archive in file (time) order.
type Reader struct {
	zr  *zip.ReadCloser
	rc  io.ReadCloser
	csv *csv.Reader
}

func Open(path string) (*Reader, error) {
	zr, err := zip.OpenReader(path)
	if err != nil {
		return nil, err
	}
	if len(zr.File) == 0 {
		zr.Close()
		return nil, errors.New("empty archive")
	}
	rc, err := zr.File[0].Open()
	if err != nil {
		zr.Close()
		return nil, err
	}
	cr := csv.NewReader(rc)
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true
	return &Reader{zr: zr, rc: rc, csv: cr}, nil
}

// Next returns the next trade, or io.EOF at the end of the file.
func (r *Reader) Next() (Trade, error) {
	for {
		rec, err := r.csv.Read()
		if err != nil {
			return Trade{}, err
		}
		if len(rec) < 7 {
			return Trade{}, fmt.Errorf("aggTrades row has %d columns, want at least 7", len(rec))
		}
		id, err := strconv.ParseInt(rec[0], 10, 64)
		if err != nil {
			continue // header row in some older archives
		}
		return parseRow(id, rec)
	}
}

func parseRow(id int64, rec []string) (Trade, error) {
	price, err := strconv.ParseFloat(rec[1], 64)
	if err != nil {
		return Trade{}, fmt.Errorf("trade %d price: %w", id, err)
	}
	qty, err := strconv.ParseFloat(rec[2], 64)
	if err != nil {
		return Trade{}, fmt.Errorf("trade %d qty: %w", id, err)
	}
	ts, err := strconv.ParseInt(rec[5], 10, 64)
	if err != nil {
		return Trade{}, fmt.Errorf("trade %d time: %w", id, err)
	}
	return Trade{
		AggID:      id,
		Price:      price,
		Qty:        qty,
		Time:       parseTimestamp(ts),
		BuyerMaker: strings.EqualFold(rec[6], "true"),
	}, nil
}

// parseTimestamp handles both units Binance has used: milliseconds before
// 2025 and microseconds from 2025 onward.
func parseTimestamp(ts int64) time.Time {
	if ts > 1e14 {
		return time.UnixMicro(ts).UTC()
	}
	return time.UnixMilli(ts).UTC()
}

func (r *Reader) Close() error {
	r.rc.Close()
	return r.zr.Close()
}
