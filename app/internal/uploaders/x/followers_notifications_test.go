package x_test

import (
	"fmt"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	x "github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/x"
)

func followerUserResult(id, handle, name string) map[string]any {
	return map[string]any{
		"__typename":       "User",
		"rest_id":          id,
		"is_blue_verified": true,
		"core": map[string]any{
			"screen_name": handle,
			"name":        name,
			"created_at":  "Sun Apr 04 22:50:42 +0000 2010",
		},
		"profile_bio":               map[string]any{"description": "synthetic bio for " + handle},
		"location":                  map[string]any{"location": "Test City"},
		"avatar":                    map[string]any{"image_url": "https://pbs.twimg.com/profile_images/test.jpg"},
		"relationship_counts":       map[string]any{"followers": 42.0, "following": 17.0},
		"tweet_counts":              map[string]any{"tweets": 99.0},
		"verification":              map[string]any{"verified": false},
		"privacy":                   map[string]any{"protected": false},
		"relationship_perspectives": map[string]any{"following": true},
	}
}

func userEntry(sortIndex string, userRes map[string]any) map[string]any {
	return map[string]any{
		"entryId":   "user-" + fmt.Sprint(userRes["rest_id"]),
		"sortIndex": sortIndex,
		"content": map[string]any{
			"entryType": "TimelineTimelineItem",
			"itemContent": map[string]any{
				"itemType":     "TimelineUser",
				"user_results": map[string]any{"result": userRes},
			},
		},
	}
}

func notificationEntry(id, sortIndex, icon, msg string, timestampMs string, actors []map[string]any, targetTweets []map[string]any) map[string]any {
	fromUsers := make([]any, 0, len(actors))
	for _, a := range actors {
		fromUsers = append(fromUsers, map[string]any{"user_results": map[string]any{"result": a}})
	}
	targets := make([]any, 0, len(targetTweets))
	for _, tw := range targetTweets {
		targets = append(targets, map[string]any{"tweet_results": map[string]any{"result": tw}})
	}
	return map[string]any{
		"entryId":   "notification-" + id,
		"sortIndex": sortIndex,
		"content": map[string]any{
			"entryType": "TimelineTimelineItem",
			"itemContent": map[string]any{
				"itemType":          "TimelineNotification",
				"id":                id,
				"notification_icon": icon,
				"rich_message":      map[string]any{"text": msg},
				"timestamp_ms":      timestampMs,
				"template": map[string]any{
					"aggregate_user_actions_v1": map[string]any{
						"from_users":     fromUsers,
						"target_objects": targets,
					},
				},
			},
		},
	}
}

func notificationsTimeline(entries ...map[string]any) map[string]any {
	list := make([]any, 0, len(entries))
	for _, e := range entries {
		list = append(list, e)
	}
	return map[string]any{
		"viewer_v2": map[string]any{
			"user_results": map[string]any{
				"result": map[string]any{
					"notification_timeline": map[string]any{
						"timeline": map[string]any{
							"instructions": []any{
								map[string]any{"type": "TimelineAddEntries", "entries": list},
							},
						},
					},
				},
			},
		},
	}
}

func recordsByType(u *recordingUploader, recordType string) []map[string]any {
	var out []map[string]any
	for _, batch := range u.batches {
		for _, env := range batch {
			if env["record_type"] == recordType {
				out = append(out, env["record"].(map[string]any))
			}
		}
	}
	return out
}

func TestNormalizeUserReadsBoth2026AndLegacyShapes(t *testing.T) {
	t.Parallel()
	u2026, ok := x.NormalizeUser(followerUserResult("501", "synth_one", "Synth One"))
	if !ok {
		t.Fatal("expected 2026 user to normalize")
	}
	if u2026.UserID != "501" || u2026.ScreenName != "synth_one" || u2026.Name != "Synth One" ||
		u2026.Bio != "synthetic bio for synth_one" || u2026.Location != "Test City" ||
		u2026.FollowersCount != 42 || u2026.FollowingCount != 17 || u2026.TweetsCount != 99 ||
		!u2026.IsBlueVerified || !u2026.IsFollowingBack || u2026.AccountCreated.Year() != 2010 {
		t.Fatalf("u2026 = %+v", u2026)
	}

	legacy, ok := x.NormalizeUser(map[string]any{
		"__typename": "User",
		"rest_id":    "502",
		"legacy": map[string]any{
			"screen_name":             "synth_legacy",
			"name":                    "Synth Legacy",
			"description":             "legacy bio",
			"location":                "Legacy Town",
			"profile_image_url_https": "https://pbs.twimg.com/legacy.jpg",
			"followers_count":         10.0,
			"friends_count":           5.0,
			"statuses_count":          3.0,
			"verified":                true,
			"protected":               true,
			"following":               false,
		},
	})
	if !ok {
		t.Fatal("expected legacy user to normalize")
	}
	if legacy.ScreenName != "synth_legacy" || legacy.Bio != "legacy bio" ||
		legacy.FollowersCount != 10 || legacy.FollowingCount != 5 || legacy.TweetsCount != 3 ||
		!legacy.IsVerified || !legacy.IsProtected || legacy.IsFollowingBack {
		t.Fatalf("legacy = %+v", legacy)
	}
}

func TestParseNotificationItemReadsLikesRepostsFollowsAndEmbeddedTweets(t *testing.T) {
	t.Parallel()
	actorA := followerUserResult("701", "synth_a", "Synth A")
	actorB := followerUserResult("702", "synth_b", "Synth B")
	myPost := tweet("9001", myID, myHandle, "shipping a feature", nil)
	page := x.ParsePage(roundTrip(t, notificationsTimeline(
		notificationEntry("n1", "900", "heart_icon", "Synth A and Synth B liked your post", "1795700000000", []map[string]any{actorA, actorB}, []map[string]any{myPost}),
		notificationEntry("n2", "899", "retweet_icon", "Synth A reposted your post", "1795699000000", []map[string]any{actorA}, []map[string]any{myPost}),
		notificationEntry("n3", "898", "person_icon", "Synth B followed you", "1795698000000", []map[string]any{actorB}, nil),
		notificationEntry("n4", "897", "bird_icon", "New login alert", "1795697000000", nil, nil),
	)))
	if len(page.Entries) != 4 {
		t.Fatalf("entries = %d", len(page.Entries))
	}
	n1 := page.Entries[0].Notifications[0]
	if n1.NotificationID != "n1" || n1.InteractionType != "like" || n1.ActorCount != 2 || len(n1.TargetPostIDs) != 1 || n1.TargetPostIDs[0] != "9001" {
		t.Fatalf("n1 = %+v", n1)
	}
	if len(page.Entries[0].Context) != 1 || page.Entries[0].Context[0].PostID != "9001" {
		t.Fatalf("embedded context = %+v", page.Entries[0].Context)
	}
	if page.Entries[1].Notifications[0].InteractionType != "repost" {
		t.Fatalf("n2 = %+v", page.Entries[1].Notifications[0])
	}
	if page.Entries[2].Notifications[0].InteractionType != "follow" {
		t.Fatalf("n3 = %+v", page.Entries[2].Notifications[0])
	}
	if page.Entries[3].Notifications[0].InteractionType != "other" {
		t.Fatalf("n4 = %+v", page.Entries[3].Notifications[0])
	}
}

func TestNotificationsStreamRecordsNotificationsAndUpdatesAggregates(t *testing.T) {
	t.Parallel()
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	actorA := followerUserResult("701", "synth_a", "Synth A")
	actorB := followerUserResult("702", "synth_b", "Synth B")
	myPost := tweet("9001", myID, myHandle, "shipping a feature", nil)
	reply := tweet("9002", "701", "synth_a", "nice work!", map[string]any{
		"legacy.in_reply_to_status_id_str": "9001",
		"legacy.in_reply_to_user_id_str":   myID,
		"legacy.in_reply_to_screen_name":   myHandle,
	})

	stream, _ := x.StreamByName("notifications")
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	// Run 1: one like by Synth A and one reply tweet.
	api := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"NotificationsTimeline|": roundTrip(t, notificationsTimeline(
				notificationEntry("n1", "900", "heart_icon", "Synth A liked your post", "1795700000000", []map[string]any{actorA}, []map[string]any{myPost}),
				itemEntry("899", reply),
			)),
		},
	}
	uploader := &recordingUploader{}
	summary, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: uploader, State: state,
		Streams: []x.Stream{stream}, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return now },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.Notifications != 2 || summary.Posts != 2 {
		t.Fatalf("run 1 summary = %+v", summary)
	}
	notifs := recordsByType(uploader, "notification")
	if len(notifs) != 2 || notifs[0]["interaction_type"] != "like" || notifs[0]["is_tweet_entry"] != false ||
		notifs[1]["interaction_type"] != "reply" || notifs[1]["is_tweet_entry"] != true {
		t.Fatalf("run 1 notifications = %+v", notifs)
	}

	// Run 2: aggregated notification n1 now has 2 likers -> treated as fresh and re-shipped.
	api2 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"NotificationsTimeline|": roundTrip(t, notificationsTimeline(
				notificationEntry("n1", "901", "heart_icon", "Synth A and Synth B liked your post", "1795700500000", []map[string]any{actorA, actorB}, []map[string]any{myPost}),
				itemEntry("899", reply),
			)),
		},
	}
	uploader2 := &recordingUploader{}
	summary2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api2, Client: uploader2, State: state,
		Streams: []x.Stream{stream}, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return now.Add(30 * time.Minute) },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary2.Notifications != 2 {
		t.Fatalf("run 2 summary = %+v", summary2)
	}
	notifs2 := recordsByType(uploader2, "notification")
	if notifs2[0]["actor_count"] != float64(2) {
		t.Fatalf("expected updated actor_count=2, got %+v", notifs2[0])
	}
}

func TestFollowersSweepTracksFollowersDetectsUnfollowersAndHandlesRefollow(t *testing.T) {
	t.Parallel()
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	u1 := followerUserResult("801", "synth_f1", "Follower One")
	u2 := followerUserResult("802", "synth_f2", "Follower Two")
	u3 := followerUserResult("803", "synth_f3", "Follower Three")
	stream, _ := x.StreamByName("followers")
	t0 := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)

	// Baseline sweep across 2 pages (with X's "0|..." end cursor on page 2).
	api1 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|":       roundTrip(t, profileTimeline(userEntry("10", u1), cursorEntry("Bottom", "cur-p2"))),
			"Followers|cur-p2": roundTrip(t, profileTimeline(userEntry("9", u2), cursorEntry("Bottom", "0|end"))),
		},
	}
	up1 := &recordingUploader{}
	sum1, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api1, Client: up1, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t0 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum1.Followers != 2 || sum1.Unfollows != 0 {
		t.Fatalf("baseline summary = %+v", sum1)
	}
	// Baseline follower_events must be tagged is_initial_snapshot=true.
	ev1 := recordsByType(up1, "follower_event")
	if len(ev1) != 2 || ev1[0]["is_initial_snapshot"] != true || ev1[1]["is_initial_snapshot"] != true {
		t.Fatalf("baseline events = %+v", ev1)
	}

	// 1 hour later (< 6h sweep interval): incremental run should sit out.
	apiWait := &fakeAPI{remaining: -1}
	upWait := &recordingUploader{}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: apiWait, Client: upWait, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t0.Add(time.Hour) },
	}).Sync(); err != nil {
		t.Fatal(err)
	}
	if len(apiWait.calls) != 0 {
		t.Fatalf("expected sweep interval gate to skip, got calls %v", apiWait.calls)
	}

	// 7 hours later: u2 unfollowed, u3 followed!
	t2 := t0.Add(7 * time.Hour)
	api2 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|": roundTrip(t, profileTimeline(userEntry("11", u3), userEntry("10", u1), cursorEntry("Bottom", "0|end"))),
		},
	}
	up2 := &recordingUploader{}
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api2, Client: up2, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t2 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Followers != 2 || sum2.Unfollows != 1 {
		t.Fatalf("sweep 2 summary = %+v", sum2)
	}
	ev2 := recordsByType(up2, "follower_event")
	if len(ev2) != 2 {
		t.Fatalf("expected 1 new follow + 1 unfollow event, got %+v", ev2)
	}
	if ev2[0]["event_type"] != "followed" || ev2[0]["follower_user_id"] != "803" || ev2[0]["is_initial_snapshot"] != false {
		t.Fatalf("new follow event = %+v", ev2[0])
	}
	if ev2[1]["event_type"] != "unfollowed" || ev2[1]["follower_user_id"] != "802" || ev2[1]["occurred_at"] != common.ISOFormat(t2) {
		t.Fatalf("unfollow event = %+v", ev2[1])
	}
	// Check the unfollowed follower row has is_following=false and unfollowed_at=t2.
	fRows := recordsByType(up2, "follower")
	foundUnfollowed := false
	for _, fr := range fRows {
		if fr["follower_user_id"] == "802" && fr["is_following"] == false && fr["unfollowed_at"] == common.ISOFormat(t2) {
			foundUnfollowed = true
		}
	}
	if !foundUnfollowed {
		t.Fatalf("missing unfollowed follower row in %+v", fRows)
	}

	// 14 hours later: u2 re-follows! follow_count must increment to 2 and unfollowed_at cleared.
	t3 := t0.Add(14 * time.Hour)
	api3 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|": roundTrip(t, profileTimeline(userEntry("12", u2), userEntry("11", u3), userEntry("10", u1), cursorEntry("Bottom", "0|end"))),
		},
	}
	up3 := &recordingUploader{}
	sum3, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api3, Client: up3, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t3 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum3.Unfollows != 0 {
		t.Fatalf("sweep 3 summary = %+v", sum3)
	}
	foundRefollow := false
	for _, fr := range recordsByType(up3, "follower") {
		if fr["follower_user_id"] == "802" && fr["is_following"] == true && fr["follow_count"] == float64(2) && fr["unfollowed_at"] == "" {
			foundRefollow = true
		}
	}
	if !foundRefollow {
		t.Fatalf("expected refollow with follow_count=2 in %+v", recordsByType(up3, "follower"))
	}
}

func TestFollowersSweepNeverMarksUnfollowersOnPartialOrRateLimitedSweep(t *testing.T) {
	t.Parallel()
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	u1 := followerUserResult("801", "synth_f1", "Follower One")
	u2 := followerUserResult("802", "synth_f2", "Follower Two")
	stream, _ := x.StreamByName("followers")
	t0 := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)

	// Baseline: u1 and u2 both follow.
	api1 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|": roundTrip(t, profileTimeline(userEntry("10", u1), userEntry("9", u2), cursorEntry("Bottom", "0|end"))),
		},
	}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api1, Client: &recordingUploader{}, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t0 },
	}).Sync(); err != nil {
		t.Fatal(err)
	}

	// Next sweep: page 1 returns u1 + cursor, page 2 hits 429 rate limit -> u2 MUST NOT be marked unfollowed!
	t2 := t0.Add(7 * time.Hour)
	api2 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|": roundTrip(t, profileTimeline(userEntry("10", u1), cursorEntry("Bottom", "cur-p2"))),
		},
		errs: map[string]error{"Followers|cur-p2": &x.RateLimitError{}},
	}
	up2 := &recordingUploader{}
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api2, Client: up2, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t2 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Unfollows != 0 || len(sum2.RateLimited) != 1 {
		t.Fatalf("partial sweep must not emit unfollows: %+v", sum2)
	}

	// Next run resumes from cur-p2, sees u2, and completes with 0 unfollows!
	api3 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|cur-p2": roundTrip(t, profileTimeline(userEntry("9", u2), cursorEntry("Bottom", "0|end"))),
		},
	}
	up3 := &recordingUploader{}
	sum3, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api3, Client: up3, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t2.Add(time.Hour) },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum3.Unfollows != 0 || len(api3.calls) != 1 || api3.calls[0] != "Followers|cur-p2" {
		t.Fatalf("resumed sweep summary=%+v calls=%v", sum3, api3.calls)
	}
}

func TestFollowersSweepAbortsUnfollowDetectionOnSuspiciouslyTruncatedResponse(t *testing.T) {
	t.Parallel()
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	// Build a 60-follower baseline.
	entries := make([]map[string]any, 0, 61)
	for i := 1; i <= 60; i++ {
		u := followerUserResult(fmt.Sprintf("%d", 1000+i), fmt.Sprintf("synth_%d", i), fmt.Sprintf("Synth %d", i))
		entries = append(entries, userEntry(fmt.Sprintf("%d", 100-i), u))
	}
	entries = append(entries, cursorEntry("Bottom", "0|end"))

	stream, _ := x.StreamByName("followers")
	t0 := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	api1 := &fakeAPI{
		remaining: -1,
		pages:     map[string]map[string]any{"Followers|": roundTrip(t, profileTimeline(entries...))},
	}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api1, Client: &recordingUploader{}, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t0 },
	}).Sync(); err != nil {
		t.Fatal(err)
	}

	// Next sweep returns only 5 users and an end cursor (< 50% of 60) -> must abort unfollow detection.
	t2 := t0.Add(7 * time.Hour)
	shortEntries := append(entries[:5], cursorEntry("Bottom", "0|end"))
	api2 := &fakeAPI{
		remaining: -1,
		pages:     map[string]map[string]any{"Followers|": roundTrip(t, profileTimeline(shortEntries...))},
	}
	up2 := &recordingUploader{}
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api2, Client: up2, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t2 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Unfollows != 0 {
		t.Fatalf("truncated sweep must abort unfollow detection, got %+v", sum2)
	}
}

func TestParseNotificationTimestampHandlesISOStringAndEpochMillis(t *testing.T) {
	t.Parallel()
	wantMillis := time.UnixMilli(1795700000000).UTC()
	wantISO := time.Date(2026, 11, 28, 20, 55, 27, 835000000, time.UTC)
	isoEntry := map[string]any{
		"itemType":          "TimelineNotification",
		"id":                "n-iso",
		"notification_icon": "heart_icon",
		"rich_message":      map[string]any{"text": "Synth liked your post"},
		"timestamp_ms":      "2026-11-28T20:55:27.835Z",
	}
	strEntry := map[string]any{
		"itemType":          "TimelineNotification",
		"id":                "n-str",
		"notification_icon": "heart_icon",
		"rich_message":      map[string]any{"text": "Synth liked your post"},
		"timestamp_ms":      "1795700000000",
	}
	numEntry := roundTrip(t, map[string]any{
		"itemType":          "TimelineNotification",
		"id":                "n-num",
		"notification_icon": "heart_icon",
		"rich_message":      map[string]any{"text": "Synth liked your post"},
		"timestamp_ms":      1795700000000,
	})
	nISO, _, ok0 := x.ParseNotificationItem("entry-iso", 0, isoEntry)
	nStr, _, ok1 := x.ParseNotificationItem("entry-str", 1, strEntry)
	nNum, _, ok2 := x.ParseNotificationItem("entry-num", 2, numEntry)
	if !ok0 || !ok1 || !ok2 {
		t.Fatalf("ok0=%v ok1=%v ok2=%v", ok0, ok1, ok2)
	}
	if !nISO.OccurredAt.Equal(wantISO) {
		t.Fatalf("ISO timestamp_ms = %v, want %v", nISO.OccurredAt, wantISO)
	}
	if !nStr.OccurredAt.Equal(wantMillis) {
		t.Fatalf("string timestamp_ms = %v, want %v", nStr.OccurredAt, wantMillis)
	}
	if !nNum.OccurredAt.Equal(wantMillis) {
		t.Fatalf("numeric timestamp_ms = %v, want %v", nNum.OccurredAt, wantMillis)
	}
}

func TestFollowersSweepContinuesPastMidSweepEmptyPageWithLiveCursor(t *testing.T) {
	t.Parallel()
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	u1 := followerUserResult("801", "synth_f1", "Follower One")
	u2 := followerUserResult("802", "synth_f2", "Follower Two")
	stream, _ := x.StreamByName("followers")
	t0 := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)

	// Baseline: u1 and u2 follow.
	api1 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|": roundTrip(t, profileTimeline(userEntry("10", u1), userEntry("9", u2), cursorEntry("Bottom", "0|end"))),
		},
	}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api1, Client: &recordingUploader{}, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t0 },
	}).Sync(); err != nil {
		t.Fatal(err)
	}

	// Next sweep: page 1 has u1, page 2 is empty with a live cursor, page 3 has u2 + terminal cursor.
	// Must NOT finalize early on page 2 and must NOT falsely unfollow u2!
	t2 := t0.Add(7 * time.Hour)
	api2 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|":          roundTrip(t, profileTimeline(userEntry("10", u1), cursorEntry("Bottom", "cur-empty"))),
			"Followers|cur-empty": roundTrip(t, profileTimeline(cursorEntry("Bottom", "cur-p3"))),
			"Followers|cur-p3":    roundTrip(t, profileTimeline(userEntry("9", u2), cursorEntry("Bottom", "0|end"))),
		},
	}
	up2 := &recordingUploader{}
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api2, Client: up2, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t2 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Unfollows != 0 || sum2.Followers != 2 || len(api2.calls) != 3 {
		t.Fatalf("mid-sweep empty page summary=%+v calls=%v", sum2, api2.calls)
	}
}

func TestFollowersSweepAbortsAfterConsecutiveEmptyPagesWithLiveCursors(t *testing.T) {
	t.Parallel()
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	u1 := followerUserResult("801", "synth_f1", "Follower One")
	u2 := followerUserResult("802", "synth_f2", "Follower Two")
	stream, _ := x.StreamByName("followers")
	t0 := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)

	api1 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|": roundTrip(t, profileTimeline(userEntry("10", u1), userEntry("9", u2), cursorEntry("Bottom", "0|end"))),
		},
	}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api1, Client: &recordingUploader{}, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t0 },
	}).Sync(); err != nil {
		t.Fatal(err)
	}

	// 3 consecutive empty pages with live advancing cursors -> abort sweep, 0 unfollows, sweep reset to idle.
	t2 := t0.Add(7 * time.Hour)
	api2 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Followers|":       roundTrip(t, profileTimeline(userEntry("10", u1), cursorEntry("Bottom", "cur-e1"))),
			"Followers|cur-e1": roundTrip(t, profileTimeline(cursorEntry("Bottom", "cur-e2"))),
			"Followers|cur-e2": roundTrip(t, profileTimeline(cursorEntry("Bottom", "cur-e3"))),
			"Followers|cur-e3": roundTrip(t, profileTimeline(cursorEntry("Bottom", "cur-e4"))),
		},
	}
	up2 := &recordingUploader{}
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api2, Client: up2, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t2 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Unfollows != 0 {
		t.Fatalf("consecutive empty pages must abort without unfollows, got %+v", sum2)
	}
	sw, err := state.FollowerSweep()
	if err != nil || sw.Status != "idle" {
		t.Fatalf("expected aborted sweep to reset to idle, got %+v err=%v", sw, err)
	}
}

func TestFollowersSweepTightenedThresholdsRejectPartialSweep(t *testing.T) {
	t.Parallel()
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	// Build a 100-follower baseline.
	entries := make([]map[string]any, 0, 101)
	for i := 1; i <= 100; i++ {
		u := followerUserResult(fmt.Sprintf("%d", 2000+i), fmt.Sprintf("synth_%d", i), fmt.Sprintf("Synth %d", i))
		entries = append(entries, userEntry(fmt.Sprintf("%d", 200-i), u))
	}
	entries = append(entries, cursorEntry("Bottom", "0|end"))

	stream, _ := x.StreamByName("followers")
	t0 := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	api1 := &fakeAPI{
		remaining: -1,
		pages:     map[string]map[string]any{"Followers|": roundTrip(t, profileTimeline(entries...))},
	}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api1, Client: &recordingUploader{}, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, ExpectedFollowers: 100,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t0 },
	}).Sync(); err != nil {
		t.Fatal(err)
	}

	// Next sweep returns only 75 of 100 (< 90% of baseline) -> must abort, 0 unfollows.
	t2 := t0.Add(7 * time.Hour)
	partial75 := append(append([]map[string]any(nil), entries[:75]...), cursorEntry("Bottom", "0|end"))
	api2 := &fakeAPI{
		remaining: -1,
		pages:     map[string]map[string]any{"Followers|": roundTrip(t, profileTimeline(partial75...))},
	}
	up2 := &recordingUploader{}
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api2, Client: up2, State: state,
		Streams: []x.Stream{stream}, BackfillPages: 5, Logger: common.NewWriterLogger(io.Discard),
		Now: func() time.Time { return t2 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Unfollows != 0 {
		t.Fatalf("75%% partial sweep must abort under 90%% baseline guard, got %+v", sum2)
	}

	// Also verify ExpectedFollowers guard (70 of 100 reported followers -> < 85% -> abort on fresh state).
	state2, err := x.OpenState(filepath.Join(t.TempDir(), "state2.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state2.Close()
	partial70 := append(append([]map[string]any(nil), entries[:70]...), cursorEntry("Bottom", "0|end"))
	api3 := &fakeAPI{
		remaining: -1,
		pages:     map[string]map[string]any{"Followers|": roundTrip(t, profileTimeline(partial70...))},
	}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api3, Client: &recordingUploader{}, State: state2,
		Streams: []x.Stream{stream}, BackfillPages: 5, ExpectedFollowers: 100,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t0 },
	}).Sync(); err != nil {
		t.Fatal(err)
	}
	sw2, err := state2.FollowerSweep()
	if err != nil || sw2.HasCompletedBaseline {
		t.Fatalf("expected <85%% of ExpectedFollowers to abort without completing baseline, got %+v err=%v", sw2, err)
	}
}

func TestGroupedNotificationPreservesAllActorsAndQueuesEngagementRefresh(t *testing.T) {
	t.Parallel()
	// A grouped repost notification with 4 actors and an ungrouped quote
	// notification must emit both notification records with every actor intact
	// (no duplicate post_engagement records in Go; Python ingest expands once)
	// and mark the target post for engagement refresh.
	t0 := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	grouped := map[string]any{
		"entryId":   "notification-grp-1",
		"sortIndex": "9001",
		"content": map[string]any{
			"entryType": "TimelineTimelineItem",
			"itemContent": map[string]any{
				"itemType":          "TimelineNotification",
				"id":                "notif-grp-repost",
				"notification_icon": "retweet_icon",
				"timestamp_ms":      "2026-11-28T11:55:00.000Z",
				"rich_message":      map[string]any{"text": "Synth One and 3 others reposted your post"},
				"template": map[string]any{
					"aggregate_user_actions_v1": map[string]any{
						"from_users": []any{
							map[string]any{"user_results": map[string]any{"result": followerUserResult("301", "synth_r1", "Synth One")}},
							map[string]any{"user_results": map[string]any{"result": followerUserResult("302", "synth_r2", "Synth Two")}},
							map[string]any{"user_results": map[string]any{"result": followerUserResult("303", "synth_r3", "Synth Three")}},
							map[string]any{"user_results": map[string]any{"result": followerUserResult("304", "synth_r4", "Synth Four")}},
						},
						"target_objects": []any{
							map[string]any{"tweet_results": map[string]any{"result": tweet("5001", myID, myHandle, "My post", nil)}},
						},
					},
				},
			},
		},
	}
	ungroupedQuote := map[string]any{
		"entryId":   "tweet-5002",
		"sortIndex": "9000",
		"content": map[string]any{
			"entryType": "TimelineTimelineItem",
			"itemContent": map[string]any{
				"itemType": "TimelineTweet",
				"tweet_results": map[string]any{
					"result": tweet("5002", "305", "synth_q1", "Great point!", map[string]any{
						"legacy.is_quote_status":      true,
						"legacy.quoted_status_id_str": "5001",
					}),
				},
			},
		},
	}
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	api := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"NotificationsTimeline|": roundTrip(t, map[string]any{
				"viewer_v2": map[string]any{
					"user_results": map[string]any{
						"result": map[string]any{
							"notification_timeline": map[string]any{
								"timeline": map[string]any{
									"instructions": []any{
										map[string]any{"type": "TimelineAddEntries", "entries": []any{grouped, ungroupedQuote}},
									},
								},
							},
						},
					},
				},
			}),
		},
	}
	uploader := &recordingUploader{}
	stream, _ := x.StreamByName("notifications")
	sum, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: uploader, State: state,
		Streams: []x.Stream{stream}, Pages: 1, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t0 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum.Notifications != 2 || sum.Engagements != 0 {
		t.Fatalf("expected 2 notifications and 0 duplicate Go engagements (expanded in Python), got %+v", sum)
	}
	notifs := recordsByType(uploader, "notification")
	if len(notifs) != 2 {
		t.Fatalf("expected 2 notification records, got %d", len(notifs))
	}
	var grpActors []any
	for _, rec := range notifs {
		if rec["notification_id"] == "notif-grp-repost" {
			grpActors, _ = rec["actors"].([]any)
		}
	}
	if len(grpActors) != 4 {
		t.Fatalf("expected all 4 grouped actors preserved on notification record, got %d", len(grpActors))
	}
	// Target post 5001 must be queued for engagement refresh.
	pending, err := state.PostsNeedingEngagementSync(10, t0, 6*time.Hour)
	if err != nil || len(pending) != 1 || pending[0].PostID != "5001" || !pending[0].NeedsRefresh {
		t.Fatalf("expected post 5001 flagged for engagement refresh, got %+v err=%v", pending, err)
	}
}

func TestHistoricalPostFirstWalkMarksRepostsAsInitialSnapshotAndLaterSyncMarksNewRepostersLive(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(30 * time.Minute)
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	// Seed a 30-day-old post and a 2-hour-old post.
	if err := state.UpsertAuthoredPost("9001", t0.Add(-30*24*time.Hour), 1, 0, 0, t0); err != nil {
		t.Fatal(err)
	}
	if err := state.UpsertAuthoredPost("9002", t0.Add(-2*time.Hour), 1, 0, 0, t0); err != nil {
		t.Fatal(err)
	}

	pages := map[string]map[string]any{
		"9001|": roundTrip(t, profileTimeline(
			userEntry("100", followerUserResult("701", "synth_old", "Synth Old")),
			cursorEntry("Bottom", "0|end"),
		)),
		"9002|": roundTrip(t, profileTimeline(
			userEntry("100", followerUserResult("702", "synth_recent", "Synth Recent")),
			cursorEntry("Bottom", "0|end"),
		)),
	}
	api := &funcAPI{
		query: func(op string, vars map[string]any) (map[string]any, error) {
			tid, _ := vars["tweetId"].(string)
			cur, _ := vars["cursor"].(string)
			return pages[tid+"|"+cur], nil
		},
	}
	engStream, _ := x.StreamByName("engagements")

	// Run 1: first walk of old post 9001 marks reposter 701 is_initial_snapshot=true;
	// recent post 9002 marks reposter 702 is_initial_snapshot=false.
	up1 := &recordingUploader{}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: up1, State: state,
		Streams: []x.Stream{engStream}, Pages: 10, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t0 },
	}).Sync(); err != nil {
		t.Fatal(err)
	}
	snapByActor := map[string]bool{}
	for _, rec := range recordsByType(up1, "post_engagement") {
		snapByActor[rec["actor_user_id"].(string)], _ = rec["is_initial_snapshot"].(bool)
	}
	if !snapByActor["701"] {
		t.Fatalf("expected historical post 9001 first-walk reposter 701 is_initial_snapshot=true, got %v", snapByActor)
	}
	if snapByActor["702"] {
		t.Fatalf("expected recent post 9002 reposter 702 is_initial_snapshot=false, got %v", snapByActor)
	}

	// Run 2: a brand-new reposter (703) reposts old post 9001 later -> is_initial_snapshot=false.
	if err := state.UpsertAuthoredPost("9001", t0.Add(-30*24*time.Hour), 2, 0, 0, t1); err != nil {
		t.Fatal(err)
	}
	pages["9001|"] = roundTrip(t, profileTimeline(
		userEntry("101", followerUserResult("703", "synth_new", "Synth New")),
		userEntry("100", followerUserResult("701", "synth_old", "Synth Old")),
		cursorEntry("Bottom", "0|end"),
	))
	up2 := &recordingUploader{}
	if _, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: up2, State: state,
		Streams: []x.Stream{engStream}, Pages: 10, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t1 },
	}).Sync(); err != nil {
		t.Fatal(err)
	}
	snapByActor2 := map[string]bool{}
	for _, rec := range recordsByType(up2, "post_engagement") {
		snapByActor2[rec["actor_user_id"].(string)], _ = rec["is_initial_snapshot"].(bool)
	}
	if snapByActor2["703"] {
		t.Fatalf("expected new reposter 703 on subsequent sync of old post to have is_initial_snapshot=false, got %v", snapByActor2)
	}
}

func TestEngagementsStreamPaginatesRetweetersQuotesRepliesAndPicksUpNewReposters(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(30 * time.Minute)
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	// Seed an authored post with 3 reposts, 1 quote, 1 reply.
	if err := state.UpsertAuthoredPost("6001", t0.Add(-2*time.Hour), 3, 1, 1, t0); err != nil {
		t.Fatal(err)
	}

	quotePost := tweet("6101", "410", "synth_quoter", "Quoting this!", map[string]any{
		"legacy.is_quote_status":      true,
		"legacy.quoted_status_id_str": "6001",
	})
	replyPost := tweet("6201", "420", "synth_replier", "@"+myHandle+" nice!", map[string]any{
		"legacy.in_reply_to_status_id_str": "6001",
		"legacy.conversation_id_str":       "6001",
	})

	api1 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Retweeters|": roundTrip(t, profileTimeline(
				userEntry("100", followerUserResult("401", "synth_rt1", "Synth RT1")),
				userEntry("99", followerUserResult("402", "synth_rt2", "Synth RT2")),
				cursorEntry("Bottom", "rt-p2"),
			)),
			"Retweeters|rt-p2": roundTrip(t, profileTimeline(
				userEntry("98", followerUserResult("402", "synth_rt2", "Synth RT2")), // duplicate across pages must dedupe
				userEntry("97", followerUserResult("403", "synth_rt3", "Synth RT3")),
				cursorEntry("Bottom", "0|end"),
			)),
			"SearchTimeline|": roundTrip(t, profileTimeline(
				itemEntry("90", quotePost),
				cursorEntry("Bottom", "0|end"),
			)),
			"TweetDetail|": roundTrip(t, profileTimeline(
				itemEntry("80", tweet("6001", myID, myHandle, "My original post", nil)),
				itemEntry("79", replyPost),
				cursorEntry("Bottom", "0|end"),
			)),
		},
	}
	up1 := &recordingUploader{}
	engStream, _ := x.StreamByName("engagements")
	sum1, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api1, Client: up1, State: state,
		Streams: []x.Stream{engStream}, Pages: 10, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t0 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	// 3 unique reposters + 1 quote + 1 reply = 5 engagements; 2 tweets (quote + reply).
	if sum1.Engagements != 5 || sum1.Posts != 2 {
		t.Fatalf("run 1 summary = %+v", sum1)
	}

	// Run 2 with unchanged counts: should make 0 API calls (already synced).
	api2 := &fakeAPI{remaining: -1}
	up2 := &recordingUploader{}
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api2, Client: up2, State: state,
		Streams: []x.Stream{engStream}, Pages: 10, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t1 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Pages != 0 || len(api2.calls) != 0 {
		t.Fatalf("expected 0 calls when counts unchanged, got %+v calls=%v", sum2, api2.calls)
	}

	// Run 3: retweet_count increases from 3 -> 4; a new reposter (404) shows up!
	// Existing reposter 401 must keep first_seen_at == t0, while 404 gets t1.
	if err := state.UpsertAuthoredPost("6001", t0.Add(-2*time.Hour), 4, 1, 1, t1); err != nil {
		t.Fatal(err)
	}
	api3 := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"Retweeters|": roundTrip(t, profileTimeline(
				userEntry("101", followerUserResult("404", "synth_rt4", "Synth RT4")),
				userEntry("100", followerUserResult("401", "synth_rt1", "Synth RT1")),
				cursorEntry("Bottom", "0|end"),
			)),
		},
	}
	up3 := &recordingUploader{}
	sum3, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api3, Client: up3, State: state,
		Streams: []x.Stream{engStream}, Pages: 10, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t1 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum3.Engagements != 2 || sum3.Pages != 1 {
		t.Fatalf("run 3 summary = %+v", sum3)
	}
	firstSeen := map[string]string{}
	for _, batch := range up3.batches {
		for _, env := range batch {
			if env["record_type"] == "post_engagement" {
				rec := env["record"].(map[string]any)
				firstSeen[rec["actor_user_id"].(string)] = rec["first_seen_at"].(string)
			}
		}
	}
	if firstSeen["401"] != common.ISOFormat(t0) {
		t.Fatalf("existing reposter 401 first_seen_at = %q, want %q", firstSeen["401"], common.ISOFormat(t0))
	}
	if firstSeen["404"] != common.ISOFormat(t1) {
		t.Fatalf("new reposter 404 first_seen_at = %q, want %q", firstSeen["404"], common.ISOFormat(t1))
	}
}

func TestEngagementsResumesLargePostAcrossRunsWithoutStarvingOtherPosts(t *testing.T) {
	t.Parallel()
	// A viral post whose Retweeters list exceeds one run's page budget must
	// persist its resume cursor, share the run's budget with other posts, and
	// finish across subsequent runs without re-reading page 1 or starving
	// older posts behind it.
	t0 := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(30 * time.Minute)
	t2 := t1.Add(30 * time.Minute)

	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	// Seed a newer viral post (4 pages of retweeters) and an older post (1 page).
	if err := state.UpsertAuthoredPost("7001", t0.Add(-1*time.Hour), 80, 0, 0, t0); err != nil {
		t.Fatal(err)
	}
	if err := state.UpsertAuthoredPost("7000", t0.Add(-48*time.Hour), 2, 0, 0, t0); err != nil {
		t.Fatal(err)
	}

	// Custom fake API that keys Retweeters by tweetId + cursor so we can verify
	// exact resume cursors and zero re-reads of page 1.
	type call struct{ op, tweetID, cursor string }
	var calls []call
	pages := map[string]map[string]any{
		"7001|": roundTrip(t, profileTimeline(
			userEntry("104", followerUserResult("501", "synth_v1", "Synth V1")),
			cursorEntry("Bottom", "v-p2"),
		)),
		"7001|v-p2": roundTrip(t, profileTimeline(
			userEntry("103", followerUserResult("502", "synth_v2", "Synth V2")),
			cursorEntry("Bottom", "v-p3"),
		)),
		"7001|v-p3": roundTrip(t, profileTimeline(
			userEntry("102", followerUserResult("503", "synth_v3", "Synth V3")),
			cursorEntry("Bottom", "v-p4"),
		)),
		"7001|v-p4": roundTrip(t, profileTimeline(
			userEntry("101", followerUserResult("504", "synth_v4", "Synth V4")),
			cursorEntry("Bottom", "0|end"),
		)),
		"7000|": roundTrip(t, profileTimeline(
			userEntry("99", followerUserResult("601", "synth_o1", "Synth O1")),
			cursorEntry("Bottom", "0|end"),
		)),
	}
	api := &funcAPI{
		query: func(op string, vars map[string]any) (map[string]any, error) {
			tid, _ := vars["tweetId"].(string)
			cur, _ := vars["cursor"].(string)
			calls = append(calls, call{op, tid, cur})
			if p, ok := pages[tid+"|"+cur]; ok {
				return p, nil
			}
			return profileTimeline(), nil
		},
	}

	engStream, _ := x.StreamByName("engagements")

	// Run 1: budget = 3 pages. Viral post 7001 is capped at 2 pages ("" and "v-p2"),
	// saving cursor "v-p3", and older post 7000 gets the remaining 1 page and finishes!
	up1 := &recordingUploader{}
	sum1, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: up1, State: state,
		Streams: []x.Stream{engStream}, Pages: 3, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t0 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum1.Pages != 3 || sum1.Engagements != 3 {
		t.Fatalf("run 1 summary = %+v, calls = %+v", sum1, calls)
	}
	wantRun1 := []call{
		{"Retweeters", "7001", ""},
		{"Retweeters", "7001", "v-p2"},
		{"Retweeters", "7000", ""},
	}
	if len(calls) != len(wantRun1) {
		t.Fatalf("run 1 calls = %+v, want %+v", calls, wantRun1)
	}
	for i := range wantRun1 {
		if calls[i] != wantRun1[i] {
			t.Fatalf("run 1 call[%d] = %+v, want %+v", i, calls[i], wantRun1[i])
		}
	}

	// Run 2: older post 7000 is already complete; viral post 7001 resumes from "v-p3"
	// (never re-reading page 1!) and finishes on "v-p4".
	calls = nil
	up2 := &recordingUploader{}
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: up2, State: state,
		Streams: []x.Stream{engStream}, Pages: 3, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t1 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Pages != 2 || sum2.Engagements != 2 {
		t.Fatalf("run 2 summary = %+v, calls = %+v", sum2, calls)
	}
	wantRun2 := []call{
		{"Retweeters", "7001", "v-p3"},
		{"Retweeters", "7001", "v-p4"},
	}
	if len(calls) != len(wantRun2) || calls[0] != wantRun2[0] || calls[1] != wantRun2[1] {
		t.Fatalf("run 2 calls = %+v, want %+v", calls, wantRun2)
	}

	// Run 3: both posts finished and within refresh window -> 0 API calls.
	calls = nil
	sum3, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: &recordingUploader{}, State: state,
		Streams: []x.Stream{engStream}, Pages: 3, BackfillPages: 0,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t2 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum3.Pages != 0 || len(calls) != 0 {
		t.Fatalf("run 3 expected 0 calls after completion, got %+v calls=%+v", sum3, calls)
	}
}

func TestPostsStreamSeedsAuthoredPostsWhenBackfillWasAlreadyDone(t *testing.T) {
	t.Parallel()
	// Simulates an existing state DB whose posts history backfill already finished
	// before authored_posts existed: the posts stream must run one paced re-walk
	// to seed older authored posts, set authored_posts_seeded, and not re-walk again.
	t0 := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(30 * time.Minute)
	state, err := x.OpenState(filepath.Join(t.TempDir(), "state.sqlite"), myHandle)
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	// Pre-populate state as if an earlier version already completed posts backfill.
	if err := state.MarkDiscovered("posts", "8002", t0.Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := state.SetBackfill("posts", "", "UserTweetsAndReplies", true, t0.Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	newestPost := tweet("8002", myID, myHandle, "Newest post", map[string]any{
		"legacy.retweet_count": 0.0, "legacy.quote_count": 0.0, "legacy.reply_count": 0.0,
	})
	olderPost := tweet("8001", myID, myHandle, "Older viral post", map[string]any{
		"legacy.retweet_count": 12.0, "legacy.quote_count": 2.0, "legacy.reply_count": 3.0,
	})
	api := &fakeAPI{
		remaining: -1,
		pages: map[string]map[string]any{
			"UserTweetsAndReplies|": roundTrip(t, profileTimeline(
				itemEntry("200", newestPost),
				cursorEntry("Bottom", "hist-p2"),
			)),
			"UserTweetsAndReplies|hist-p2": roundTrip(t, profileTimeline(
				itemEntry("100", olderPost),
				cursorEntry("Bottom", ""),
			)),
		},
	}

	postsStream, _ := x.StreamByName("posts")

	// Run 1: detects backfill.Done without authored_posts_seeded -> re-walks hist-p2
	// and seeds olderPost (8001) into authored_posts!
	sum1, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: &recordingUploader{}, State: state,
		Streams: []x.Stream{postsStream}, Pages: 1, BackfillPages: 2,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t0 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum1.Pages != 2 {
		t.Fatalf("run 1 expected 2 pages (catch-up + 1-time seed backfill), got %+v", sum1)
	}
	pending, err := state.PostsNeedingEngagementSync(10, t0, 6*time.Hour)
	if err != nil || len(pending) != 1 || pending[0].PostID != "8001" || pending[0].RetweetCount != 12 {
		t.Fatalf("expected older post 8001 seeded into authored_posts, got %+v err=%v", pending, err)
	}
	seeded, err := state.HasFlag("authored_posts_seeded")
	if err != nil || !seeded {
		t.Fatalf("expected authored_posts_seeded flag set after re-walk completed, got %v err=%v", seeded, err)
	}

	// Run 2: authored_posts_seeded is now set -> only 1 catch-up page, no re-walk.
	api.calls = nil
	sum2, err := (&x.Runner{
		Account: myHandle, UserID: myID, API: api, Client: &recordingUploader{}, State: state,
		Streams: []x.Stream{postsStream}, Pages: 1, BackfillPages: 2,
		Logger: common.NewWriterLogger(io.Discard), Now: func() time.Time { return t1 },
	}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Pages != 1 || len(api.calls) != 1 {
		t.Fatalf("run 2 expected only 1 catch-up page after seed complete, got %+v calls=%v", sum2, api.calls)
	}
}

type funcAPI struct {
	query func(op string, vars map[string]any) (map[string]any, error)
}

func (f *funcAPI) Discover() error        { return nil }
func (f *funcAPI) RemainingRequests() int { return -1 }
func (f *funcAPI) Query(op string, vars map[string]any) (map[string]any, error) {
	return f.query(op, vars)
}
