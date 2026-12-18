// Package netx has HTTP helpers: a client with a User-Agent and crash-safe downloads.
package netx

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// Client sends a User-Agent with every request.
type Client struct {
	UA   string
	HTTP *http.Client
}

func New(ua string) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	tr.ResponseHeaderTimeout = 60 * time.Second
	return &Client{UA: ua, HTTP: &http.Client{Transport: tr}}
}

// StatusError is returned for HTTP responses outside 2xx.
type StatusError struct {
	URL  string
	Code int
}

func (e *StatusError) Error() string { return fmt.Sprintf("GET %s: HTTP %d", e.URL, e.Code) }

// IsStatus reports whether err is an HTTP error with one of these codes.
func IsStatus(err error, codes ...int) bool {
	var se *StatusError
	if !errors.As(err, &se) {
		return false
	}
	for _, c := range codes {
		if se.Code == c {
			return true
		}
	}
	return false
}

// Get sends a GET request, retrying twice after a network error or a 429/5xx
// answer (mirrors and proxies fail now and then). The caller closes the body
// of a 2xx response; other responses are returned as *StatusError.
func (c *Client) Get(ctx context.Context, url string, header http.Header) (*http.Response, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 3 * time.Second):
			}
		}
		resp, err := c.get(ctx, url, header)
		if err == nil || ctx.Err() != nil || IsStatus(err, http.StatusNotFound, http.StatusGone, http.StatusRequestedRangeNotSatisfiable) {
			return resp, err
		}
		var se *StatusError
		if errors.As(err, &se) && se.Code != http.StatusTooManyRequests && se.Code < 500 {
			return resp, err
		}
		lastErr = err
	}
	return nil, lastErr
}

func (c *Client) get(ctx context.Context, url string, header http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	req.Header.Set("User-Agent", c.UA)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
		resp.Body.Close()
		return resp, &StatusError{URL: url, Code: resp.StatusCode}
	}
	return resp, nil
}

// Bytes fetches a whole (small) document, with a timeout.
func (c *Client) Bytes(ctx context.Context, url string, timeout time.Duration) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	resp, err := c.Get(ctx, url, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

// stallReader cancels a transfer that makes no progress for `limit`.
type stallReader struct {
	r     io.Reader
	timer *time.Timer
	limit time.Duration
}

func (s *stallReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if n > 0 {
		s.timer.Reset(s.limit)
	}
	return n, err
}

func fsyncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// Download fetches url to dest atomically.
//
// Data goes to dest.part and is resumed with an HTTP Range request if a
// previous attempt was interrupted (power loss, network drop). Only a complete
// (and, if given, checksum-verified) file is renamed into place.
func (c *Client) Download(ctx context.Context, url, dest, md5hex string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	part := dest + ".part"
	var offset int64
	if st, err := os.Stat(part); err == nil {
		offset = st.Size()
	}
	header := http.Header{}
	if offset > 0 {
		header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	resp, err := c.Get(ctx, url, header)
	switch {
	case IsStatus(err, http.StatusRequestedRangeNotSatisfiable): // already complete
	case err != nil:
		return err
	default:
		defer resp.Body.Close()
		flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
		if offset > 0 && resp.StatusCode == http.StatusPartialContent {
			flags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
		} else if offset > 0 {
			slog.Info("server ignored range request, restarting", "url", url)
		}
		f, err := os.OpenFile(part, flags, 0o644)
		if err != nil {
			return err
		}
		const stall = 5 * time.Minute
		timer := time.AfterFunc(stall, cancel)
		_, err = io.CopyBuffer(f, &stallReader{r: resp.Body, timer: timer, limit: stall}, make([]byte, 1<<20))
		timer.Stop()
		if err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return fmt.Errorf("download %s: %w", url, err)
		}
	}
	if md5hex != "" {
		f, err := os.Open(part)
		if err != nil {
			return err
		}
		h := md5.New()
		_, err = io.Copy(h, f)
		f.Close()
		if err != nil {
			return err
		}
		if hex.EncodeToString(h.Sum(nil)) != md5hex {
			os.Remove(part)
			return fmt.Errorf("checksum mismatch for %s", url)
		}
	}
	if err := os.Rename(part, dest); err != nil {
		return err
	}
	return fsyncDir(filepath.Dir(dest))
}
