package load

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// ErrBusy says rush-load is running another sale's buyers.
var ErrBusy = errors.New("load: a run is under way")

// ErrNoRun says rush-load has not run yet.
var ErrNoRun = errors.New("load: no run yet")

// Client asks a rush-load -serve for runs.
type Client struct {
	URL, Token string
	HTTP       *http.Client
}

// NewClient returns a client of the rush-load at url.
func NewClient(url, token string) *Client {
	return &Client{URL: strings.TrimSuffix(url, "/"), Token: token, HTTP: &http.Client{Timeout: 5 * time.Second}}
}

// Status is the latest run as rush-load has it.
type Status struct {
	Done   bool   `json:"done"`
	Report Report `json:"report"`
}

// Load starts buyers at a sale; ErrBusy while another run is under way.
func (c *Client) Load(ctx context.Context, sale string, buyers int) error {
	return c.do(ctx, "POST", "/runs", map[string]any{"sale": sale, "buyers": buyers}, nil)
}

// Latest returns the latest run so far; ErrNoRun if there is none.
func (c *Client) Latest(ctx context.Context) (Status, error) {
	var st Status
	err := c.do(ctx, "GET", "/runs/latest", nil, &st)
	return st, err
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.URL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return err
	}
	switch {
	case res.StatusCode == http.StatusConflict:
		return ErrBusy
	case res.StatusCode == http.StatusNotFound && method == "GET":
		return ErrNoRun
	case res.StatusCode/100 != 2:
		return fmt.Errorf("load: %s %s: %s %s", method, path, res.Status, bytes.TrimSpace(raw))
	case out != nil:
		return json.Unmarshal(raw, out)
	}
	return nil
}
