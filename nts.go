package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	apiBaseURL          = "https://www.nts.live/api/v2"
	ntsSiteURL          = "https://www.nts.live"
	pageSize            = 100
	maxTracklistWorkers = 4
	maxResponseBytes    = 32 << 20
	requestInterval     = 250 * time.Millisecond
	initialRetryDelay   = time.Second
	maxRetryAfter       = time.Minute
	maxRetries          = 3
)

type Client struct {
	HTTPClient *http.Client
	BaseURL    string

	mu              sync.Mutex
	nextRequest     time.Time
	requestInterval time.Duration
	retryDelay      time.Duration
}

func NewClient() *Client {
	return &Client{
		HTTPClient:      &http.Client{Timeout: 30 * time.Second},
		BaseURL:         apiBaseURL,
		requestInterval: requestInterval,
		retryDelay:      initialRetryDelay,
	}
}

type ShowData struct {
	ShowSlug string        `json:"show_slug"`
	NTSURL   string        `json:"nts_url"`
	Episodes []EpisodeData `json:"episodes"`
}

type EpisodeData struct {
	Name         string   `json:"name"`
	EpisodeAlias string   `json:"episode_alias"`
	Datetime     string   `json:"datetime"`
	NTSURL       string   `json:"nts_url"`
	SeriesURL    string   `json:"series_url"`
	Description  string   `json:"description"`
	Genres       []string `json:"genres"`
	MediaURL     string   `json:"media_url,omitempty"`
	MediaSource  string   `json:"media_source,omitempty"`
	TracklistCSV string   `json:"tracklist_csv"`
	Tracks       []Track  `json:"-"`
}

type Track struct {
	Artist             string          `json:"artist"`
	Title              string          `json:"title"`
	UID                json.RawMessage `json:"uid"`
	Offset             json.RawMessage `json:"offset"`
	Duration           json.RawMessage `json:"duration"`
	OffsetEstimate     json.RawMessage `json:"offset_estimate"`
	DurationEstimate   json.RawMessage `json:"duration_estimate"`
	ACRID              json.RawMessage `json:"acr_id"`
	DeezerTrackID      json.RawMessage `json:"deezer_track_id"`
	ISRCID             json.RawMessage `json:"isrc_id"`
	MusicBrainzTrackID json.RawMessage `json:"musicbrainz_track_id"`
}

type episode struct {
	Name         string        `json:"name"`
	Description  string        `json:"description"`
	EpisodeAlias string        `json:"episode_alias"`
	ShowAlias    string        `json:"show_alias"`
	Broadcast    string        `json:"broadcast"`
	Genres       []genre       `json:"genres"`
	AudioSources []audioSource `json:"audio_sources"`
	Links        []apiLink     `json:"links"`
}

type genre struct {
	Value string `json:"value"`
}

type audioSource struct {
	URL    string `json:"url"`
	Source string `json:"source"`
}

type apiLink struct {
	Rel  string `json:"rel"`
	Href string `json:"href"`
}

type apiPage[T any] struct {
	Metadata struct {
		Resultset struct {
			Count  int `json:"count"`
			Offset int `json:"offset"`
		} `json:"resultset"`
	} `json:"metadata"`
	Results []T `json:"results"`
}

func (c *Client) FetchShow(ctx context.Context, showSlug string) (ShowData, error) {
	if err := validateSlug(showSlug); err != nil {
		return ShowData{}, fmt.Errorf("invalid show slug: %w", err)
	}
	if c == nil || c.HTTPClient == nil {
		return ShowData{}, errors.New("NTS API client has no HTTP client")
	}

	endpoint, err := url.JoinPath(c.BaseURL, "shows", showSlug, "episodes")
	if err != nil {
		return ShowData{}, fmt.Errorf("build episodes URL: %w", err)
	}
	episodes, err := fetchPages[episode](ctx, c, endpoint)
	if err != nil {
		return ShowData{}, fmt.Errorf("fetch episodes for %q: %w", showSlug, err)
	}
	for _, item := range episodes {
		if err := validateSlug(item.EpisodeAlias); err != nil {
			return ShowData{}, fmt.Errorf("invalid episode alias %q: %w", item.EpisodeAlias, err)
		}
		if item.ShowAlias != "" {
			if err := validateSlug(item.ShowAlias); err != nil {
				return ShowData{}, fmt.Errorf("invalid show alias %q in episode %q: %w", item.ShowAlias, item.EpisodeAlias, err)
			}
		}
	}

	tracklists, err := c.fetchTracklists(ctx, episodes)
	if err != nil {
		return ShowData{}, err
	}

	seriesURL := ntsSiteURL + "/shows/" + showSlug
	result := ShowData{
		ShowSlug: showSlug,
		NTSURL:   seriesURL,
		Episodes: make([]EpisodeData, len(episodes)),
	}
	for i, item := range episodes {
		episodeShowSlug := item.ShowAlias
		if episodeShowSlug == "" {
			episodeShowSlug = showSlug
		}

		genres := make([]string, 0, len(item.Genres))
		for _, itemGenre := range item.Genres {
			genres = append(genres, itemGenre.Value)
		}

		mediaURL, mediaSource := firstMediaSource(item.AudioSources)
		result.Episodes[i] = EpisodeData{
			Name:         item.Name,
			EpisodeAlias: item.EpisodeAlias,
			Datetime:     item.Broadcast,
			NTSURL:       ntsSiteURL + "/shows/" + episodeShowSlug + "/" + item.EpisodeAlias,
			SeriesURL:    seriesURL,
			Description:  item.Description,
			Genres:       genres,
			MediaURL:     mediaURL,
			MediaSource:  mediaSource,
			TracklistCSV: filepath.ToSlash(filepath.Join("tracklistings", item.EpisodeAlias+".csv")),
			Tracks:       tracklists[i],
		}
	}
	return result, nil
}

func (c *Client) fetchTracklists(ctx context.Context, episodes []episode) ([][]Track, error) {
	tracklists := make([][]Track, len(episodes))
	if len(episodes) == 0 {
		return tracklists, nil
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int)
	failures := make(chan error, 1)
	reportError := func(err error) {
		select {
		case failures <- err:
		default:
		}
		cancel()
	}

	workerCount := maxTracklistWorkers
	if len(episodes) < workerCount {
		workerCount = len(episodes)
	}
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for index := range jobs {
				if workCtx.Err() != nil {
					return
				}
				endpoint, err := c.tracklistEndpoint(episodes[index].Links)
				if err != nil {
					reportError(fmt.Errorf("episode %q tracklist URL: %w", episodes[index].EpisodeAlias, err))
					return
				}
				if endpoint == "" {
					continue
				}
				tracks, err := fetchPages[Track](workCtx, c, endpoint)
				if err != nil {
					reportError(fmt.Errorf("fetch tracklist for episode %q: %w", episodes[index].EpisodeAlias, err))
					return
				}
				tracklists[index] = tracks
			}
		}()
	}

enqueue:
	for index := range episodes {
		select {
		case jobs <- index:
		case <-workCtx.Done():
			break enqueue
		}
	}
	close(jobs)
	workers.Wait()

	select {
	case err := <-failures:
		return nil, err
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return tracklists, nil
}

func (c *Client) tracklistEndpoint(links []apiLink) (string, error) {
	var href string
	for _, link := range links {
		if link.Rel == "tracklist" {
			href = link.Href
			break
		}
	}
	if href == "" {
		return "", nil
	}

	base, err := url.Parse(c.BaseURL)
	if err != nil {
		return "", fmt.Errorf("parse API base URL: %w", err)
	}
	target, err := url.Parse(href)
	if err != nil {
		return "", fmt.Errorf("parse tracklist URL: %w", err)
	}
	if !target.IsAbs() {
		target = base.ResolveReference(target)
	}
	if target.Scheme != base.Scheme || target.Host != base.Host {
		return "", errors.New("tracklist URL is outside the NTS API origin")
	}
	basePath := strings.TrimRight(base.Path, "/")
	if basePath != "" && target.Path != basePath && !strings.HasPrefix(target.Path, basePath+"/") {
		return "", errors.New("tracklist URL is outside the NTS API path")
	}
	return target.String(), nil
}

func fetchPages[T any](ctx context.Context, client *Client, endpoint string) ([]T, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse API URL: %w", err)
	}
	var all []T
	offset := 0
	for {
		query := parsed.Query()
		query.Set("offset", strconv.Itoa(offset))
		query.Set("limit", strconv.Itoa(pageSize))
		parsed.RawQuery = query.Encode()

		var page apiPage[T]
		if err := client.getJSON(ctx, parsed.String(), &page); err != nil {
			return nil, err
		}
		resultset := page.Metadata.Resultset
		if resultset.Count < 0 {
			return nil, fmt.Errorf("API returned negative result count %d", resultset.Count)
		}
		if resultset.Offset != offset {
			return nil, fmt.Errorf("API returned offset %d, requested %d", resultset.Offset, offset)
		}
		if len(page.Results) == 0 {
			if offset < resultset.Count {
				return nil, fmt.Errorf("API returned an empty page at offset %d before count %d", offset, resultset.Count)
			}
			return all, nil
		}
		if resultset.Offset+len(page.Results) > resultset.Count {
			return nil, fmt.Errorf("API returned results past count %d at offset %d", resultset.Count, offset)
		}

		all = append(all, page.Results...)
		nextOffset := resultset.Offset + len(page.Results)
		if nextOffset >= resultset.Count {
			return all, nil
		}
		if nextOffset <= offset {
			return nil, fmt.Errorf("API pagination did not advance beyond offset %d", offset)
		}
		offset = nextOffset
	}
}

func (c *Client) getJSON(ctx context.Context, endpoint string, target any) error {
	for attempt := 0; ; attempt++ {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return fmt.Errorf("create API request: %w", err)
		}
		request.Header.Set("Accept", "application/json")
		request.Header.Set("User-Agent", "nts-shows-data/1.0")

		if err := c.waitForRequest(ctx); err != nil {
			return fmt.Errorf("wait to request %s: %w", request.URL.Redacted(), err)
		}
		response, err := c.HTTPClient.Do(request)
		if err != nil {
			return fmt.Errorf("request %s: %w", request.URL.Redacted(), err)
		}
		if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
			body, _ := io.ReadAll(io.LimitReader(response.Body, 1024))
			response.Body.Close()
			requestErr := fmt.Errorf("request %s: HTTP %s: %s", request.URL.Redacted(), response.Status, strings.TrimSpace(string(body)))
			if attempt >= maxRetries || !retryableStatus(response.StatusCode) {
				return requestErr
			}
			delay := c.retryDelay * time.Duration(1<<attempt)
			if value := response.Header.Get("Retry-After"); value != "" {
				retryAfter, err := parseRetryAfter(value, time.Now())
				if err != nil {
					return fmt.Errorf("%w: %v", requestErr, err)
				}
				if retryAfter > delay {
					delay = retryAfter
				}
			}
			c.pauseRequests(delay)
			continue
		}

		decoder := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes))
		err = decoder.Decode(target)
		response.Body.Close()
		if err != nil {
			return fmt.Errorf("decode response from %s: %w", request.URL.Redacted(), err)
		}
		return nil
	}
}

func (c *Client) waitForRequest(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.mu.Lock()
		wait := time.Until(c.nextRequest)
		if wait <= 0 {
			c.nextRequest = time.Now().Add(c.requestInterval)
			c.mu.Unlock()
			return nil
		}
		c.mu.Unlock()

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) pauseRequests(delay time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if next := time.Now().Add(delay); next.After(c.nextRequest) {
		c.nextRequest = next
	}
}

func retryableStatus(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func parseRetryAfter(value string, now time.Time) (time.Duration, error) {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 {
			return 0, nil
		}
		if seconds > int64(maxRetryAfter/time.Second) {
			return 0, fmt.Errorf("Retry-After %q exceeds maximum wait of %s", value, maxRetryAfter)
		}
		return time.Duration(seconds) * time.Second, nil
	} else if errors.Is(err, strconv.ErrRange) {
		return 0, fmt.Errorf("Retry-After %q exceeds maximum wait of %s", value, maxRetryAfter)
	}
	if date, err := http.ParseTime(value); err == nil {
		delay := date.Sub(now)
		if delay > maxRetryAfter {
			return 0, fmt.Errorf("Retry-After %q exceeds maximum wait of %s", value, maxRetryAfter)
		}
		if delay > 0 {
			return delay, nil
		}
	}
	return 0, nil
}

func firstMediaSource(sources []audioSource) (string, string) {
	for _, source := range sources {
		if strings.TrimSpace(source.URL) != "" {
			return source.URL, source.Source
		}
	}
	return "", ""
}

func validateSlug(slug string) error {
	if slug == "" || len(slug) > 200 {
		return errors.New("must contain between 1 and 200 lowercase letters, digits, or hyphens")
	}
	for _, character := range slug {
		if (character < 'a' || character > 'z') && (character < '0' || character > '9') && character != '-' {
			return errors.New("must contain only lowercase letters, digits, or hyphens")
		}
	}
	return nil
}

func WriteShowData(outputDir string, show ShowData) error {
	if err := validateSlug(show.ShowSlug); err != nil {
		return fmt.Errorf("invalid show slug: %w", err)
	}
	if outputDir == "" {
		return errors.New("output directory must not be empty")
	}

	showDir := filepath.Join(outputDir, show.ShowSlug)
	tracklistDir := filepath.Join(showDir, "tracklistings")
	if err := os.MkdirAll(tracklistDir, 0o755); err != nil {
		return fmt.Errorf("create tracklist directory: %w", err)
	}
	for _, episode := range show.Episodes {
		if err := validateSlug(episode.EpisodeAlias); err != nil {
			return fmt.Errorf("invalid episode alias %q: %w", episode.EpisodeAlias, err)
		}
		filename := filepath.Join(tracklistDir, episode.EpisodeAlias+".csv")
		if err := writeTracklistCSV(filename, episode.Tracks); err != nil {
			return fmt.Errorf("write tracklist for episode %q: %w", episode.EpisodeAlias, err)
		}
	}

	manifestPath := filepath.Join(showDir, "episodes.json")
	file, err := os.Create(manifestPath)
	if err != nil {
		return fmt.Errorf("create episode manifest: %w", err)
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(show); err != nil {
		file.Close()
		return fmt.Errorf("encode episode manifest: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close episode manifest: %w", err)
	}
	return nil
}

func writeTracklistCSV(filename string, tracks []Track) error {
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	writer := csv.NewWriter(file)
	if err := writer.Write([]string{
		"artist",
		"title",
		"uid",
		"offset",
		"duration",
		"offset_estimate",
		"duration_estimate",
		"acr_id",
		"deezer_track_id",
		"isrc_id",
		"musicbrainz_track_id",
	}); err != nil {
		file.Close()
		return err
	}
	for _, track := range tracks {
		row := []string{
			track.Artist,
			track.Title,
			rawValue(track.UID),
			rawValue(track.Offset),
			rawValue(track.Duration),
			rawValue(track.OffsetEstimate),
			rawValue(track.DurationEstimate),
			rawValue(track.ACRID),
			rawValue(track.DeezerTrackID),
			rawValue(track.ISRCID),
			rawValue(track.MusicBrainzTrackID),
		}
		if err := writer.Write(row); err != nil {
			file.Close()
			return err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func rawValue(value json.RawMessage) string {
	value = bytes.TrimSpace(value)
	if len(value) == 0 || bytes.Equal(value, []byte("null")) {
		return ""
	}
	var text string
	if err := json.Unmarshal(value, &text); err == nil {
		return text
	}
	return string(value)
}
