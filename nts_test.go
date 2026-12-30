package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFetchShowPaginatesAndWritesEpisodeData(t *testing.T) {
	var pageOffsets []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/shows/test-show/episodes":
			pageOffsets = append(pageOffsets, r.URL.Query().Get("offset"))
			offset := r.URL.Query().Get("offset")
			if r.URL.Query().Get("limit") != "100" {
				t.Errorf("request limit = %q, want 100", r.URL.Query().Get("limit"))
			}

			switch offset {
			case "0":
				fmt.Fprintf(w, `{"metadata":{"resultset":{"count":2,"offset":0,"limit":1}},"results":[{"name":"Episode One","description":"First description","episode_alias":"episode-one","show_alias":"test-show","broadcast":"2026-12-21T18:00:00+00:00","genres":[{"value":"House"},{"value":"Disco"}],"audio_sources":[{"source":"soundcloud","url":"https://soundcloud.com/example/one"}],"links":[{"rel":"tracklist","href":%q}]}]}`,
					"/shows/test-show/episodes/episode-one/tracklist")
			case "1":
				fmt.Fprintf(w, `{"metadata":{"resultset":{"count":2,"offset":1,"limit":1}},"results":[{"name":"Episode Two","description":"Second description","episode_alias":"episode-two","show_alias":"test-show","broadcast":"2026-12-28T18:00:00+00:00","genres":[{"value":"Jazz"}],"audio_sources":[{"source":"mixcloud","url":"https://mixcloud.com/example/two"}],"links":[{"rel":"tracklist","href":%q}]}]}`,
					"/shows/test-show/episodes/episode-two/tracklist")
			default:
				http.Error(w, "unexpected offset", http.StatusBadRequest)
			}
		case "/shows/test-show/episodes/episode-one/tracklist":
			fmt.Fprint(w, `{"metadata":{"resultset":{"count":1,"offset":0,"limit":1}},"results":[{"artist":"Artist","title":"Track \"One\"","uid":null,"offset":123,"duration":"03:21","offset_estimate":null,"duration_estimate":null,"acr_id":"acr-1","deezer_track_id":null,"isrc_id":"isrc-1","musicbrainz_track_id":"mb-1"}]}`)
		case "/shows/test-show/episodes/episode-two/tracklist":
			fmt.Fprint(w, `{"metadata":{"resultset":{"count":0,"offset":0,"limit":0}},"results":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := NewClient()
	client.BaseURL = server.URL
	client.HTTPClient = server.Client()
	client.requestInterval = 0

	show, err := client.FetchShow(context.Background(), "test-show")
	if err != nil {
		t.Fatalf("FetchShow() error = %v", err)
	}
	if !reflect.DeepEqual(pageOffsets, []string{"0", "1"}) {
		t.Fatalf("episode page offsets = %v, want [0 1]", pageOffsets)
	}
	if show.ShowSlug != "test-show" {
		t.Errorf("ShowSlug = %q, want test-show", show.ShowSlug)
	}
	if show.NTSURL != "https://www.nts.live/shows/test-show" {
		t.Errorf("NTSURL = %q", show.NTSURL)
	}
	if len(show.Episodes) != 2 {
		t.Fatalf("got %d episodes, want 2", len(show.Episodes))
	}

	first := show.Episodes[0]
	if first.Name != "Episode One" || first.Description != "First description" {
		t.Errorf("first episode metadata = %#v", first)
	}
	if first.Datetime != "2026-12-21T18:00:00+00:00" {
		t.Errorf("first episode datetime = %q", first.Datetime)
	}
	if first.NTSURL != "https://www.nts.live/shows/test-show/episode-one" {
		t.Errorf("first episode NTSURL = %q", first.NTSURL)
	}
	if first.SeriesURL != show.NTSURL {
		t.Errorf("first episode SeriesURL = %q, want %q", first.SeriesURL, show.NTSURL)
	}
	if !reflect.DeepEqual(first.Genres, []string{"House", "Disco"}) {
		t.Errorf("first episode genres = %v", first.Genres)
	}
	if first.MediaSource != "soundcloud" || first.MediaURL != "https://soundcloud.com/example/one" {
		t.Errorf("first episode media = (%q, %q)", first.MediaSource, first.MediaURL)
	}
	if len(first.Tracks) != 1 || first.Tracks[0].Artist != "Artist" || first.Tracks[0].Title != `Track "One"` {
		t.Errorf("first episode tracks = %#v", first.Tracks)
	}
	if second := show.Episodes[1]; second.MediaSource != "mixcloud" || second.MediaURL != "https://mixcloud.com/example/two" {
		t.Errorf("second episode media = (%q, %q)", second.MediaSource, second.MediaURL)
	}

	outputDir := t.TempDir()
	if err := WriteShowData(outputDir, show); err != nil {
		t.Fatalf("WriteShowData() error = %v", err)
	}

	manifestBytes, err := os.ReadFile(filepath.Join(outputDir, "test-show", "episodes.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var manifest ShowData
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("decode manifest: %v", err)
	}
	if len(manifest.Episodes) != 2 || manifest.Episodes[0].TracklistCSV != "tracklistings/episode-one.csv" {
		t.Errorf("manifest episodes = %#v", manifest.Episodes)
	}
	if manifest.Episodes[0].Datetime != "2026-12-21T18:00:00+00:00" ||
		manifest.Episodes[1].Datetime != "2026-12-28T18:00:00+00:00" {
		t.Errorf("manifest episode datetimes = (%q, %q)", manifest.Episodes[0].Datetime, manifest.Episodes[1].Datetime)
	}

	csvBytes, err := os.ReadFile(filepath.Join(outputDir, "test-show", "tracklistings", "episode-one.csv"))
	if err != nil {
		t.Fatalf("read tracklist CSV: %v", err)
	}
	rows, err := csv.NewReader(bytes.NewReader(csvBytes)).ReadAll()
	if err != nil {
		t.Fatalf("parse tracklist CSV: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("tracklist CSV has %d rows, want header and one track", len(rows))
	}
	if len(rows[0]) != 11 || rows[0][0] != "artist" || rows[0][1] != "title" {
		t.Errorf("tracklist CSV header = %v", rows[0])
	}
	wantTrack := []string{"Artist", `Track "One"`, "", "123", "03:21", "", "", "acr-1", "", "isrc-1", "mb-1"}
	if !reflect.DeepEqual(rows[1], wantTrack) {
		t.Errorf("tracklist CSV track = %v", rows[1])
	}

	emptyCSV, err := os.ReadFile(filepath.Join(outputDir, "test-show", "tracklistings", "episode-two.csv"))
	if err != nil {
		t.Fatalf("read empty tracklist CSV: %v", err)
	}
	emptyRows, err := csv.NewReader(bytes.NewReader(emptyCSV)).ReadAll()
	if err != nil {
		t.Fatalf("parse empty tracklist CSV: %v", err)
	}
	if len(emptyRows) != 1 {
		t.Errorf("empty tracklist CSV has %d rows, want header only", len(emptyRows))
	}
}

func TestFetchShowRejectsInvalidSlug(t *testing.T) {
	client := NewClient()
	if _, err := client.FetchShow(context.Background(), "../outside"); err == nil {
		t.Fatal("FetchShow() accepted a path-like show slug")
	}
}

func TestRequestSpacingAcrossWorkers(t *testing.T) {
	client := NewClient()
	client.requestInterval = 30 * time.Millisecond
	const workers = 4
	times := make(chan time.Time, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := client.waitForRequest(context.Background()); err != nil {
				t.Errorf("waitForRequest: %v", err)
				return
			}
			times <- time.Now()
		}()
	}
	wg.Wait()
	close(times)

	var starts []time.Time
	for now := range times {
		starts = append(starts, now)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i].Before(starts[j]) })
	for i := 1; i < len(starts); i++ {
		if elapsed := starts[i].Sub(starts[i-1]); elapsed < client.requestInterval-10*time.Millisecond {
			t.Errorf("requests %d and %d were spaced %s apart", i, i+1, elapsed)
		}
	}
	if len(starts) != workers {
		t.Errorf("got %d requests, want %d", len(starts), workers)
	}
}

func TestRequestWaitRespectsCancellation(t *testing.T) {
	client := NewClient()
	client.pauseRequests(time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := client.waitForRequest(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waitForRequest() = %v, want deadline exceeded", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("cancellation did not interrupt request wait")
	}
}

func TestGetJSONRetriesTemporaryErrors(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch attempts.Add(1) {
		case 1:
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limited", http.StatusTooManyRequests)
		case 2:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		default:
			fmt.Fprint(w, `{"ok":true}`)
		}
	}))
	defer server.Close()

	client := NewClient()
	client.HTTPClient = server.Client()
	client.requestInterval = 0
	client.retryDelay = time.Millisecond
	start := time.Now()
	var result struct {
		OK bool `json:"ok"`
	}
	if err := client.getJSON(context.Background(), server.URL, &result); err != nil {
		t.Fatal(err)
	}
	if !result.OK || attempts.Load() != 3 {
		t.Fatalf("result = %+v, attempts = %d", result, attempts.Load())
	}
	if elapsed := time.Since(start); elapsed < time.Second {
		t.Errorf("Retry-After was not respected: elapsed %s", elapsed)
	}
}

func TestGetJSONStopsRetrying(t *testing.T) {
	for _, tt := range []struct {
		name       string
		status     int
		retryAfter string
		attempts   int32
		errorText  string
	}{
		{"persistent server error", http.StatusBadGateway, "", maxRetries + 1, "502"},
		{"permanent error", http.StatusNotFound, "", 1, "404"},
		{"excessive retry after", http.StatusTooManyRequests, "61", 1, "exceeds maximum"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.Header().Set("Retry-After", tt.retryAfter)
				http.Error(w, "failure", tt.status)
			}))
			defer server.Close()
			client := NewClient()
			client.HTTPClient = server.Client()
			client.requestInterval = 0
			client.retryDelay = time.Millisecond
			err := client.getJSON(context.Background(), server.URL, &struct{}{})
			if err == nil || !strings.Contains(err.Error(), tt.errorText) {
				t.Errorf("getJSON() error = %v, want %q", err, tt.errorText)
			}
			if got := attempts.Load(); got != tt.attempts {
				t.Errorf("attempts = %d, want %d", got, tt.attempts)
			}
		})
	}
}

func TestGetJSONBackoffIncreases(t *testing.T) {
	var starts []time.Time
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		starts = append(starts, time.Now())
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	client := NewClient()
	client.HTTPClient = server.Client()
	client.requestInterval = 0
	client.retryDelay = 20 * time.Millisecond
	if err := client.getJSON(context.Background(), server.URL, &struct{}{}); err == nil {
		t.Fatal("getJSON() succeeded despite persistent failures")
	}
	if len(starts) != maxRetries+1 {
		t.Fatalf("got %d attempts, want %d", len(starts), maxRetries+1)
	}
	for i := 1; i < len(starts); i++ {
		want := client.retryDelay * time.Duration(1<<(i-1))
		if elapsed := starts[i].Sub(starts[i-1]); elapsed < want-5*time.Millisecond {
			t.Errorf("retry %d waited %s, want at least %s", i, elapsed, want-5*time.Millisecond)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		value string
		want  time.Duration
	}{
		{"5", 5 * time.Second},
		{now.Add(10 * time.Second).Format(http.TimeFormat), 10 * time.Second},
		{now.Add(-time.Second).Format(http.TimeFormat), 0},
		{"invalid", 0},
	} {
		got, err := parseRetryAfter(tt.value, now)
		if err != nil || got != tt.want {
			t.Errorf("parseRetryAfter(%q) = %s, %v; want %s", tt.value, got, err, tt.want)
		}
	}
}
