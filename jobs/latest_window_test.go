package jobs

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/Ptt-Alertor/ptt-alertor/models/article"
	"github.com/Ptt-Alertor/ptt-alertor/models/board"
	"github.com/Ptt-Alertor/ptt-alertor/models/subscription"
	"github.com/Ptt-Alertor/ptt-alertor/models/user"
)

type latestWindowCursorDriver struct {
	saved  article.Articles
	onSave func()
	err    error
}

func (d *latestWindowCursorDriver) GetArticles(string) article.Articles { return d.saved }
func (d *latestWindowCursorDriver) Delete(string) error                 { return nil }
func (d *latestWindowCursorDriver) Save(_ string, articles article.Articles) error {
	d.onSave()
	if d.err != nil {
		return d.err
	}
	d.saved = articles
	return nil
}

func TestCheckerEnablesLatestWindowOnlyOutsideStock(t *testing.T) {
	t.Setenv("BOARD_ALLOWLIST", "")
	original := fetchNewArticlesForCheck
	defer func() { fetchNewArticlesForCheck = original }()
	for _, name := range []string{"HardwareSale", "gamesale", "Stock", "stock", "STOCK"} {
		bd := &board.Board{Name: name, LatestWindowOnly: true}
		called := false
		fetchNewArticlesForCheck = func(context.Context, *board.Board) error {
			called = true
			want := name == "HardwareSale" || name == "gamesale"
			if bd.LatestWindowOnly != want {
				t.Errorf("%s latest-window=%t, want %t", name, bd.LatestWindowOnly, want)
			}
			return errors.New("stop before notification processing")
		}
		checkNewArticle(context.Background(), bd, nil)
		if !called {
			t.Fatalf("%s was not fetched", name)
		}
	}
}

func TestLatestWindowCheckerPreservesDurableEnqueueBeforeCursor(t *testing.T) {
	for _, stage := range []string{"success", "fetch", "subscriber", "user", "outbox", "save", "empty window"} {
		t.Run(stage, func(t *testing.T) {
			t.Setenv("BOARD_ALLOWLIST", "")
			originalFetch, originalKeyword, originalAuthor := fetchNewArticlesForCheck, keywordSubscribersForBoard, authorSubscribersForBoard
			originalUser, originalEnqueue := findNotificationUser, enqueueNotification
			defer func() {
				fetchNewArticlesForCheck, keywordSubscribersForBoard, authorSubscribersForBoard = originalFetch, originalKeyword, originalAuthor
				findNotificationUser, enqueueNotification = originalUser, originalEnqueue
			}()
			var order []string
			old := article.Articles{{Code: "M.99.A.OLD"}}
			latest := article.Articles{
				{ID: 100, Code: "M.100.A.AAA", Title: "new article"},
				{ID: 100, Code: "M.100.A.BBB", Title: "new article"},
			}
			wantErr := errors.New(stage + " failed")
			driver := &latestWindowCursorDriver{saved: old, onSave: func() { order = append(order, "save") }}
			if stage == "save" {
				driver.err = wantErr
			}
			bd := board.NewBoard(driver, nil)
			bd.Name = "macshop"
			fetchNewArticlesForCheck = func(_ context.Context, b *board.Board) error {
				if !b.LatestWindowOnly {
					t.Fatal("generic checker did not opt in")
				}
				b.NewArticles, b.OnlineArticles = latest, latest
				if stage == "empty window" {
					b.NewArticles = article.Articles{}
					b.OnlineArticles = article.Articles{{Code: "unparseable"}}
				}
				if stage == "fetch" {
					return wantErr
				}
				return nil
			}
			keywordSubscribersForBoard = func(string) ([]string, error) {
				if stage == "subscriber" {
					return nil, wantErr
				}
				return []string{"subscriber"}, nil
			}
			authorSubscribersForBoard = func(string) ([]string, error) { return nil, nil }
			findNotificationUser = func(string) (user.User, error) {
				if stage == "user" {
					return user.User{}, wantErr
				}
				return user.User{Enable: true, Profile: user.Profile{Account: "subscriber", Discord: true}, Subscribes: subscription.Subscriptions{{Board: "macshop", Keywords: []string{"new"}}}}, nil
			}
			enqueueNotification = func(context.Context, string, []string, string, bool) error {
				order = append(order, "enqueue")
				if stage == "outbox" {
					return wantErr
				}
				return nil
			}
			checkNewArticle(context.Background(), bd, nil)
			wantOrder := []string(nil)
			if stage == "success" || stage == "save" {
				wantOrder = []string{"enqueue", "enqueue", "save"}
			}
			if stage == "outbox" {
				wantOrder = []string{"enqueue"}
			}
			if !reflect.DeepEqual(order, wantOrder) {
				t.Fatalf("operation order=%v, want %v", order, wantOrder)
			}
			wantSaved := old
			if stage == "success" {
				wantSaved = latest
			}
			if !reflect.DeepEqual(driver.saved, wantSaved) {
				t.Fatalf("cursor=%#v, want %#v", driver.saved, wantSaved)
			}
		})
	}
}
