package web

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

func get(t *testing.T, h http.Handler, path string) (*http.Response, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
	b, _ := io.ReadAll(rec.Result().Body)
	return rec.Result(), string(b)
}

func TestPage(t *testing.T) {
	h := New(slog.New(slog.DiscardHandler), Options{Seats: 400, PerBuyer: 4, Buyers: 2000, Price: 4500, Reservation: 2 * time.Minute,
		SaleFor: 10 * time.Minute, Faults: true, Webhooks: true, BreakFor: 30 * time.Second, SiteURL: "https://lab.example"})
	res, page := get(t, h, "/")
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Security-Policy") != CSP {
		t.Fatalf("page: %d, CSP %q", res.StatusCode, res.Header.Get("Content-Security-Policy"))
	}
	for _, want := range []string{Notice, "400 seats at 45.00 credits", "2000 virtual buyers", "up to 4 seats", "lasts 2 minutes unpaid",
		"10 minutes at most", "For 30 seconds", `data-scenario="bank_timeout"`, `data-faults="true"`, `data-per-buyer="4"`,
		`href="https://lab.example/projects/rush"`} {
		if !strings.Contains(page, want) {
			t.Errorf("page lacks %q", want)
		}
	}
	// No card fields, no inline script or style, nothing from elsewhere.
	for _, bad := range []*regexp.Regexp{
		regexp.MustCompile(`(?i)<input[^>]*(card|cvc|cvv|expir|pan\b)`),
		regexp.MustCompile(`<script>`), regexp.MustCompile(`(?i)\sstyle=`), regexp.MustCompile(`(?i)\son[a-z]+=`),
		regexp.MustCompile(`(src|href)="(https?:)?//[^"]*"[^>]*>\s*</script>`),
	} {
		if m := bad.FindString(page); m != "" {
			t.Errorf("page has %q", m)
		}
	}
	assets := regexp.MustCompile(`(?:src|href)="(/static/[^"]+)"`).FindAllStringSubmatch(page, -1)
	if len(assets) != 3 {
		t.Errorf("assets %v", assets)
	}
	for _, m := range assets {
		res, body := get(t, h, m[1])
		if res.StatusCode != http.StatusOK || body == "" || !strings.Contains(m[1], "?v=") ||
			!strings.Contains(res.Header.Get("Cache-Control"), "max-age=31536000") {
			t.Errorf("%s: %d, cache %q", m[1], res.StatusCode, res.Header.Get("Cache-Control"))
		}
	}
	// The script builds nodes, never HTML from strings.
	_, js := get(t, h, "/static/rush.js")
	if m := regexp.MustCompile(`innerHTML|outerHTML|insertAdjacentHTML|document\.write|eval\(|new Function`).FindString(js); m != "" {
		t.Errorf("the script uses %s", m)
	}
	if res, _ := get(t, h, "/nope"); res.StatusCode != http.StatusNotFound {
		t.Errorf("/nope: %d", res.StatusCode)
	}

	h = New(slog.New(slog.DiscardHandler), Options{Seats: 4, PerBuyer: 2})
	_, page = get(t, h, "/")
	for _, want := range []string{`data-faults="false"`, `data-fault="leader" disabled`, `data-fault="hooks" disabled`} {
		if !strings.Contains(page, want) {
			t.Errorf("without faults, the page lacks %q", want)
		}
	}
}
