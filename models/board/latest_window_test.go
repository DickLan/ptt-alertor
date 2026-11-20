package board

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/Ptt-Alertor/ptt-alertor/models/article"
	"github.com/Ptt-Alertor/ptt-alertor/ptt/rss"
)

func TestLatestWindowOnlySkipsHistoryAndDoesNotReplaySavedWindow(t *testing.T) {
	for _, name := range []string{"HardwareSale", "macshop", "pc_shopping", "GameSale"} {
		t.Run(name, func(t *testing.T) {
			source := &catchUpTestSource{
				atom:       catchUpArticleRange(150, 131),
				currentErr: errors.New("history would trigger a challenge"),
			}
			bd := newCatchUpTestBoard(catchUpTestDriver{
				saved: catchUpArticleRange(100, 99), initialized: true,
			}, source, 20)
			bd.Name, bd.LatestWindowOnly = name, true
			got, online, err := newArticlesContext(context.Background(), bd)
			if err != nil || !reflect.DeepEqual(got, source.atom) || !reflect.DeepEqual(online, source.atom) {
				t.Fatalf("latest-window result = %#v, %#v, %v", got, online, err)
			}
			if source.currentCalls != 0 || len(source.htmlCalls) != 0 {
				t.Fatalf("latest-window mode accessed history: current=%d HTML=%v", source.currentCalls, source.htmlCalls)
			}
			// Model the caller committing the current window after durable enqueue.
			bd.driver = catchUpTestDriver{saved: online, initialized: true}
			got, _, err = newArticlesContext(context.Background(), bd)
			if err != nil || len(got) != 0 || source.currentCalls != 0 || len(source.htmlCalls) != 0 {
				t.Fatalf("committed window replayed or retried history: new=%#v err=%v", got, err)
			}
		})
	}
}

func TestLatestWindowOnlyCannotDisableStockHistory(t *testing.T) {
	for _, name := range []string{"Stock", "stock", "STOCK", " sToCk "} {
		t.Run(name, func(t *testing.T) {
			wantErr := errors.New("Stock history remains strict")
			source := &catchUpTestSource{atom: catchUpArticleRange(150, 131), currentErr: wantErr}
			bd := newCatchUpTestBoard(catchUpTestDriver{saved: catchUpArticleRange(100, 99), initialized: true}, source, 20)
			bd.Name, bd.LatestWindowOnly = name, true
			got, online, err := newArticlesContext(context.Background(), bd)
			if !errors.Is(err, wantErr) || got != nil || !reflect.DeepEqual(online, source.atom) || source.currentCalls != 1 {
				t.Fatalf("Stock was allowed to discard history: new=%#v online=%#v err=%v calls=%d", got, online, err, source.currentCalls)
			}
		})
	}
}

func TestLatestWindowOnlyPreservesSameSecondIdentities(t *testing.T) {
	a, b := catchUpArticle(100, "AAA"), catchUpArticle(100, "BBB")
	source := &catchUpTestSource{atom: article.Articles{catchUpArticle(101, "NEW"), b}}
	bd := newCatchUpTestBoard(catchUpTestDriver{saved: article.Articles{a}, initialized: true}, source, 20)
	bd.LatestWindowOnly = true
	got, _, err := newArticlesContext(context.Background(), bd)
	if err != nil || len(got) != 2 || got[1].Identity() != b.Identity() || source.currentCalls != 0 {
		t.Fatalf("same-second identity was lost: %#v, %v", got, err)
	}
}

func TestLatestWindowOnlyPreservesFailureAndBaselineBoundaries(t *testing.T) {
	t.Run("ambiguous empty window is not an initial baseline", func(t *testing.T) {
		source := &catchUpTestSource{atom: article.Articles{{Code: "unparseable"}}}
		bd := newCatchUpTestBoard(catchUpTestDriver{saved: catchUpArticleRange(100, 99), initialized: true}, source, 20)
		bd.LatestWindowOnly = true
		got, online, err := newArticlesContext(context.Background(), bd)
		if err != nil || got == nil || len(got) != 0 || !reflect.DeepEqual(online, source.atom) || source.currentCalls != 0 || len(source.htmlCalls) != 0 {
			t.Fatalf("ambiguous window changed baseline/history behavior: %#v, %#v, %v", got, online, err)
		}
	})
	t.Run("cursor read failure is not a missing cursor", func(t *testing.T) {
		wantErr := errors.New("Redis unavailable")
		source := &catchUpTestSource{atom: catchUpArticleRange(150, 131)}
		bd := newCatchUpTestBoard(catchUpTestDriver{err: wantErr}, source, 20)
		bd.LatestWindowOnly = true
		got, online, err := newArticlesContext(context.Background(), bd)
		if !errors.Is(err, wantErr) || got != nil || online != nil {
			t.Fatalf("cursor read failure swallowed: %#v, %#v, %v", got, online, err)
		}
	})
	t.Run("latest fetch failure is not abandoned history", func(t *testing.T) {
		source := &catchUpTestSource{atomErr: rss.ErrTemporarilyUnavailable}
		bd := newCatchUpTestBoard(catchUpTestDriver{saved: catchUpArticleRange(100, 99), initialized: true}, source, 20)
		bd.LatestWindowOnly = true
		got, online, err := newArticlesContext(context.Background(), bd)
		if !errors.Is(err, rss.ErrTemporarilyUnavailable) || got != nil || online != nil || source.currentCalls != 0 || len(source.htmlCalls) != 0 {
			t.Fatalf("latest fetch failure swallowed: %#v, %#v, %v", got, online, err)
		}
	})
	t.Run("cancelled poll cannot consume a latest window", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		source := &catchUpTestSource{atom: catchUpArticleRange(150, 131)}
		bd := newCatchUpTestBoard(catchUpTestDriver{saved: catchUpArticleRange(100, 99), initialized: true}, source, 20)
		bd.LatestWindowOnly = true
		got, _, err := newArticlesContext(ctx, bd)
		if !errors.Is(err, context.Canceled) || got != nil || source.currentCalls != 0 {
			t.Fatalf("cancelled poll consumed latest window: %#v, %v", got, err)
		}
	})
	t.Run("uninitialized board retains silent baseline", func(t *testing.T) {
		source := &catchUpTestSource{atom: catchUpArticleRange(150, 131)}
		bd := newCatchUpTestBoard(catchUpTestDriver{}, source, 20)
		bd.LatestWindowOnly = true
		got, online, err := newArticlesContext(context.Background(), bd)
		if err != nil || got != nil || !reflect.DeepEqual(online, source.atom) || source.currentCalls != 0 {
			t.Fatalf("initial baseline changed: %#v, %#v, %v", got, online, err)
		}
	})
}
