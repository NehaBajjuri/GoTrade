package replay

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const sampleCSV = `agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker,is_best_match
4157759250,47427.88000000,0.00767000,6995196824,6995196839,1796688000004000,True,True
4157759251,47427.79000000,0.00011000,6995196840,6995196840,1735689600123,False,True
`

func writeZip(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "sample.zip")
	f, _ := os.Create(path)
	zw := zip.NewWriter(f)
	w, _ := zw.Create("sample.csv")
	io.WriteString(w, sampleCSV)
	zw.Close()
	f.Close()
	return path
}

func TestReaderParsesRowsAndBothTimestampUnits(t *testing.T) {
	r, err := Open(writeZip(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	a, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	if a.AggID != 4157759250 || a.Price != 47427.88 || a.Qty != 0.00767 || !a.BuyerMaker {
		t.Fatalf("unexpected first trade: %+v", a)
	}
	if want := time.UnixMicro(1796688000004000).UTC(); !a.Time.Equal(want) {
		t.Fatalf("microsecond timestamp: got %v want %v", a.Time, want)
	}

	b, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	if b.BuyerMaker || !b.Time.Equal(time.UnixMilli(1735689600123).UTC()) {
		t.Fatalf("unexpected second trade: %+v", b)
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestDownloadVerifiesChecksum(t *testing.T) {
	src := writeZip(t, t.TempDir())
	body, _ := os.ReadFile(src)
	sum := sha256.Sum256(body)
	good := hex.EncodeToString(sum[:])
	checksum := good

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if filepath.Ext(r.URL.Path) == ".CHECKSUM" {
			io.WriteString(w, checksum+"  file.zip\n")
			return
		}
		w.Write(body)
	}))
	defer srv.Close()

	// Point the downloader at the test server for this test.
	client := &http.Client{Transport: rewrite{srv.URL}}
	dir := t.TempDir()
	day := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)

	path, err := Download(t.Context(), client, "BTCUSDT", day, dir)
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	if filepath.Base(path) != "BTCUSDT-aggTrades-2026-12-08.zip" {
		t.Fatalf("unexpected name %s", path)
	}

	os.Remove(path)
	checksum = "0000000000000000000000000000000000000000000000000000000000000000"
	if _, err := Download(t.Context(), client, "BTCUSDT", day, dir); err == nil {
		t.Fatal("expected checksum mismatch error")
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("a corrupt download must not be kept, found %d files", len(entries))
	}
}

type rewrite struct{ base string }

func (r rewrite) RoundTrip(req *http.Request) (*http.Response, error) {
	u := r.base + req.URL.Path
	out, _ := http.NewRequestWithContext(req.Context(), req.Method, u, nil)
	return http.DefaultTransport.RoundTrip(out)
}
