package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"
)

type staticVersionPart struct {
	Feed        string
	FeedVersion string
	UpdatedAt   *time.Time
	StartDate   string
	EndDate     string
}

type cachedOfflineBundle struct {
	version string
	etag    string
	gzBytes []byte
}

type offlineBundlePayload struct {
	Version       string           `json:"v"`
	Timezone      string           `json:"tz"`
	Feeds         []string         `json:"feeds"`
	StopGroups    [][]any          `json:"stop_groups"`
	Stops         [][]any          `json:"stops"`
	Routes        [][]any          `json:"routes"`
	Services      [][]any          `json:"services"`
	CalendarDates map[string][]int `json:"calendar_dates"`
	Trips         [][]any          `json:"trips"`
}

func computeStaticVersionKey(parts []staticVersionPart) string {
	if len(parts) == 0 {
		return ""
	}
	sorted := make([]staticVersionPart, len(parts))
	copy(sorted, parts)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Feed < sorted[j].Feed
	})
	tokens := make([]string, 0, len(sorted))
	for _, p := range sorted {
		upd := ""
		if p.UpdatedAt != nil {
			upd = p.UpdatedAt.UTC().Format(time.RFC3339Nano)
		}
		tokens = append(tokens, fmt.Sprintf("%s=%s|%s|%s-%s", p.Feed, p.FeedVersion, upd, p.StartDate, p.EndDate))
	}
	return strings.Join(tokens, ";")
}

// GetOfflineBundle serves a compact versioned snapshot of the entire static transit schedule
// (stop groups, stops, routes, service calendars, trips, and stop times) so mobile clients
// can evaluate timetables and departures 100% offline after a lightweight /v1/meta check.
func (h *Handler) GetOfflineBundle(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	// Bump HTTP server write deadline so slower mobile connections finish transferring the bundle cleanly.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(60 * time.Second))

	currentVer, err := h.queryStaticVersionKey(ctx)
	if err != nil {
		h.internalErr(w, "query static version", err)
		return
	}

	h.bundleMu.RLock()
	cached := h.bundleCache
	h.bundleMu.RUnlock()

	if cached == nil || cached.version != currentVer {
		cached, err = h.rebuildOfflineBundle(ctx, currentVer)
		if err != nil {
			h.internalErr(w, "build offline bundle", err)
			return
		}
	}

	w.Header().Set("ETag", cached.etag)
	w.Header().Set("X-Static-Version", cached.version)
	setCacheControl(w, 60)

	if match := strings.TrimSpace(r.Header.Get("If-None-Match")); match != "" && etagMatches(match, cached.etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("format")), "gz") {
		w.Header().Set("Content-Type", "application/gzip")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(cached.gzBytes)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(cached.gzBytes)
		return
	}

	// Default JSON response for diagnostic tools / curl without ?format=gz.
	gr, err := gzip.NewReader(bytes.NewReader(cached.gzBytes))
	if err != nil {
		h.internalErr(w, "decompress cached offline bundle", err)
		return
	}
	defer gr.Close()

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, gr)
}

func (h *Handler) queryStaticVersionKey(ctx context.Context) (string, error) {
	rows, err := h.pool.Query(ctx, `
		SELECT feed, COALESCE(feed_version, ''), feed_start_date, feed_end_date, last_updated_at
		FROM feed_state
		ORDER BY feed
	`)
	if err != nil {
		return "", err
	}
	defer rows.Close()

	var parts []staticVersionPart
	for rows.Next() {
		var p staticVersionPart
		var startD, endD *time.Time
		if err := rows.Scan(&p.Feed, &p.FeedVersion, &startD, &endD, &p.UpdatedAt); err != nil {
			return "", err
		}
		if startD != nil {
			p.StartDate = startD.Format("2006-01-02")
		}
		if endD != nil {
			p.EndDate = endD.Format("2006-01-02")
		}
		parts = append(parts, p)
	}
	return computeStaticVersionKey(parts), rows.Err()
}

func (h *Handler) rebuildOfflineBundle(ctx context.Context, expectedVer string) (*cachedOfflineBundle, error) {
	h.bundleBuildMu.Lock()
	defer h.bundleBuildMu.Unlock()

	h.bundleMu.RLock()
	cached := h.bundleCache
	h.bundleMu.RUnlock()
	if cached != nil && cached.version == expectedVer {
		return cached, nil
	}

	freshVer, err := h.queryStaticVersionKey(ctx)
	if err != nil {
		return nil, err
	}
	payload, err := h.collectOfflineBundlePayload(ctx, freshVer)
	if err != nil {
		return nil, err
	}

	rawJSON, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return nil, err
	}
	if _, err := gz.Write(rawJSON); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}

	sum := sha256.Sum256(buf.Bytes())
	next := &cachedOfflineBundle{
		version: freshVer,
		etag:    fmt.Sprintf(`"%s"`, hex.EncodeToString(sum[:12])),
		gzBytes: buf.Bytes(),
	}

	h.bundleMu.Lock()
	h.bundleCache = next
	h.bundleMu.Unlock()
	return next, nil
}

func (h *Handler) collectOfflineBundlePayload(ctx context.Context, version string) (*offlineBundlePayload, error) {
	feeds := []string{"ztm", "pks"}
	feedIdxOf := func(f string) int {
		switch f {
		case "ztm":
			return 0
		case "pks":
			return 1
		default:
			for i, existing := range feeds {
				if existing == f {
					return i
				}
			}
			feeds = append(feeds, f)
			return len(feeds) - 1
		}
	}

	// 1. Stop groups
	sgRows, err := h.pool.Query(ctx, `
		SELECT group_id, name, lat, lon, operators
		FROM stop_groups
		ORDER BY name ASC, group_id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer sgRows.Close()

	stopGroups := make([][]any, 0, 1500)
	groupIdxMap := make(map[string]int, 1500)
	for sgRows.Next() {
		var gid, name string
		var lat, lon float64
		var ops []string
		if err := sgRows.Scan(&gid, &name, &lat, &lon, &ops); err != nil {
			return nil, err
		}
		opsMask := 0
		for _, op := range ops {
			opsMask |= 1 << feedIdxOf(op)
		}
		groupIdxMap[gid] = len(stopGroups)
		stopGroups = append(stopGroups, []any{gid, name, lat, lon, opsMask})
	}
	if err := sgRows.Err(); err != nil {
		return nil, err
	}

	// 2. Stops
	stopRows, err := h.pool.Query(ctx, `
		SELECT feed, stop_id, COALESCE(group_id, ''), stop_name,
		       COALESCE(stop_code, ''), platform_code, is_on_demand, stop_lat, stop_lon
		FROM stops
		ORDER BY feed ASC, platform_code ASC, stop_name ASC, stop_id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer stopRows.Close()

	stops := make([][]any, 0, 3000)
	stopIdxMap := make(map[string]int, 3000)
	for stopRows.Next() {
		var feed, rawID, gid, name, code, platformCode string
		var onDemand bool
		var lat, lon float64
		if err := stopRows.Scan(&feed, &rawID, &gid, &name, &code, &platformCode, &onDemand, &lat, &lon); err != nil {
			return nil, err
		}
		gIdx := -1
		if gid != "" {
			if foundIdx, ok := groupIdxMap[gid]; ok {
				gIdx = foundIdx
			}
		}
		onDemandInt := 0
		if onDemand {
			onDemandInt = 1
		}
		stopIdxMap[feed+":"+rawID] = len(stops)
		stops = append(stops, []any{feedIdxOf(feed), rawID, gIdx, name, code, platformCode, onDemandInt, lat, lon})
	}
	if err := stopRows.Err(); err != nil {
		return nil, err
	}

	// 3. Routes (sorted naturally so clients get sorted routes directly)
	rRows, err := h.pool.Query(ctx, `
		SELECT feed, route_id, route_short_name, COALESCE(route_long_name, ''),
		       route_type, COALESCE(route_color, ''), COALESCE(route_text_color, '')
		FROM routes
	`)
	if err != nil {
		return nil, err
	}
	defer rRows.Close()

	var routeDTOs []routeSummaryDTO
	for rRows.Next() {
		var rt routeSummaryDTO
		var rawID string
		if err := rRows.Scan(&rt.Operator, &rawID, &rt.ShortName, &rt.LongName, &rt.RouteType, &rt.Color, &rt.TextColor); err != nil {
			return nil, err
		}
		rt.ID = rt.Operator + ":" + rawID
		routeDTOs = append(routeDTOs, rt)
	}
	if err := rRows.Err(); err != nil {
		return nil, err
	}
	sortRoutesNaturally(routeDTOs)

	routes := make([][]any, 0, len(routeDTOs))
	routeIdxMap := make(map[string]int, len(routeDTOs))
	for _, rt := range routeDTOs {
		feed, rawID, _ := parseCanonicalID(rt.ID)
		routeIdxMap[rt.ID] = len(routes)
		routes = append(routes, []any{feedIdxOf(feed), rawID, rt.ShortName, rt.LongName, rt.RouteType, rt.Color, rt.TextColor})
	}

	// 4. Calendar dates & service index dictionary
	services := make([][]any, 0, 64)
	serviceIdxMap := make(map[string]int, 64)
	getSvcIdx := func(feed, svcID string) int {
		key := feed + ":" + svcID
		if idx, ok := serviceIdxMap[key]; ok {
			return idx
		}
		idx := len(services)
		serviceIdxMap[key] = idx
		services = append(services, []any{feedIdxOf(feed), svcID})
		return idx
	}

	calRows, err := h.pool.Query(ctx, `
		SELECT feed, service_id, service_date
		FROM calendar_dates
		WHERE exception_type = 1
		ORDER BY service_date ASC, feed ASC, service_id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer calRows.Close()

	calDates := make(map[string][]int)
	for calRows.Next() {
		var feed, svcID string
		var dt time.Time
		if err := calRows.Scan(&feed, &svcID, &dt); err != nil {
			return nil, err
		}
		ds := dt.Format("2006-01-02")
		calDates[ds] = append(calDates[ds], getSvcIdx(feed, svcID))
	}
	if err := calRows.Err(); err != nil {
		return nil, err
	}

	// 5. Trips metadata
	tRows, err := h.pool.Query(ctx, `
		SELECT feed, trip_id, route_id, service_id, COALESCE(trip_headsign, ''),
		       direction_id, COALESCE(brigade, ''), wheelchair_accessible, COALESCE(shape_id, '')
		FROM trips
		ORDER BY feed ASC, trip_id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer tRows.Close()

	type rawTrip struct {
		feedIdx    int
		rawID      string
		routeIdx   int
		svcIdx     int
		headsign   string
		dirID      int
		brigade    string
		wheelchair int
		shapeID    string
		flatST     []int
	}
	tripList := make([]rawTrip, 0, 12000)
	tripIdxMap := make(map[string]int, 12000)
	for tRows.Next() {
		var feed, rawTID, rawRID, svcID, headsign, brigade, shapeID string
		var dirID, wheelchair int
		if err := tRows.Scan(&feed, &rawTID, &rawRID, &svcID, &headsign, &dirID, &brigade, &wheelchair, &shapeID); err != nil {
			return nil, err
		}
		rIdx, ok := routeIdxMap[feed+":"+rawRID]
		if !ok {
			continue
		}
		wcInt := 0
		if wheelchair == 1 {
			wcInt = 1
		}
		tripIdxMap[feed+":"+rawTID] = len(tripList)
		tripList = append(tripList, rawTrip{
			feedIdx:    feedIdxOf(feed),
			rawID:      rawTID,
			routeIdx:   rIdx,
			svcIdx:     getSvcIdx(feed, svcID),
			headsign:   headsign,
			dirID:      dirID,
			brigade:    brigade,
			wheelchair: wcInt,
			shapeID:    shapeID,
		})
	}
	if err := tRows.Err(); err != nil {
		return nil, err
	}

	// 6. Stop times grouped cleanly into each trip's flat integer slice [stopIdx, seq, arrSecs, depSecs, flags...]
	stRows, err := h.pool.Query(ctx, `
		SELECT feed, trip_id, stop_sequence, stop_id, arrival_secs, departure_secs, pickup_type, drop_off_type
		FROM stop_times
		ORDER BY feed ASC, trip_id ASC, stop_sequence ASC
	`)
	if err != nil {
		return nil, err
	}
	defer stRows.Close()

	for stRows.Next() {
		var feed, rawTID, rawSID string
		var seq, arr, dep, pickup, dropOff int
		if err := stRows.Scan(&feed, &rawTID, &seq, &rawSID, &arr, &dep, &pickup, &dropOff); err != nil {
			return nil, err
		}
		tIdx, okT := tripIdxMap[feed+":"+rawTID]
		sIdx, okS := stopIdxMap[feed+":"+rawSID]
		if !okT || !okS {
			continue
		}
		flags := (pickup & 3) | ((dropOff & 3) << 2)
		tripList[tIdx].flatST = append(tripList[tIdx].flatST, sIdx, seq, arr, dep, flags)
	}
	if err := stRows.Err(); err != nil {
		return nil, err
	}

	trips := make([][]any, 0, len(tripList))
	for _, t := range tripList {
		st := t.flatST
		if st == nil {
			st = []int{}
		}
		trips = append(trips, []any{
			t.feedIdx, t.rawID, t.routeIdx, t.svcIdx, t.headsign,
			t.dirID, t.brigade, t.wheelchair, t.shapeID, st,
		})
	}

	return &offlineBundlePayload{
		Version:       version,
		Timezone:      h.cfg.Timezone,
		Feeds:         feeds,
		StopGroups:    stopGroups,
		Stops:         stops,
		Routes:        routes,
		Services:      services,
		CalendarDates: calDates,
		Trips:         trips,
	}, nil
}

func etagMatches(headerVal, targetETag string) bool {
	if strings.TrimSpace(headerVal) == "*" {
		return true
	}
	for _, part := range strings.Split(headerVal, ",") {
		candidate := strings.TrimSpace(part)
		candidate = strings.TrimPrefix(candidate, "W/")
		if candidate == targetETag || candidate == strings.TrimPrefix(targetETag, "W/") {
			return true
		}
	}
	return false
}
