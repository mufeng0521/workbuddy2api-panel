package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/pool"
	"github.com/linguo2625469/workbuddy2api-panel/internal/upstream"
)

func TestNextFire(t *testing.T) {
	loc := time.Local
	now := time.Date(2026, 7, 27, 10, 0, 0, 0, loc)
	next := nextFire(now, []int{9, 21})
	if next.Hour() != 21 || next.Day() != 27 {
		t.Errorf("next=%v want 21:00 same day", next)
	}
	now = time.Date(2026, 7, 27, 22, 0, 0, 0, loc)
	next = nextFire(now, []int{9, 21})
	if next.Hour() != 9 || next.Day() != 28 {
		t.Errorf("next=%v want 09:00 next day", next)
	}
	now = time.Date(2026, 7, 27, 9, 0, 0, 0, loc)
	next = nextFire(now, []int{9})
	if next.Day() != 28 {
		t.Errorf("exact match should roll to next day: %v", next)
	}
}

func TestNextFireMergesSchedules(t *testing.T) {
	now := time.Date(2026, 7, 27, 20, 0, 0, 0, time.Local)
	next := nextFire(now, []int{9, 21, 22})
	if next.Hour() != 21 {
		t.Errorf("next=%v want 21 (earliest of 21/22)", next)
	}
}

// TestNextWakeKeepaliveOnly 签到已过点时按保活整点唤醒。
func TestNextWakeKeepaliveOnly(t *testing.T) {
	s := New(Config{CheckinHours: []int{9}, KeepaliveHours: []int{22},
		TravelDisabled: true, ActivityDisabled: true})
	at, kinds := s.nextWake(time.Date(2026, 9, 11, 20, 0, 0, 0, time.Local))
	if want := time.Date(2026, 9, 11, 22, 0, 0, 0, time.Local); !at.Equal(want) {
		t.Errorf("next=%v want %v", at, want)
	}
	if len(kinds) != 1 || kinds[0] != taskKeepalive {
		t.Errorf("kinds=%v want [keepalive]", kinds)
	}
}

// TestNextWakeSameInstantFiresAll 签到与保活配到同一整点时两类任务都要执行。
func TestNextWakeSameInstantFiresAll(t *testing.T) {
	s := New(Config{
		CheckinHours:     []int{9, 22},
		TravelHours:      []int{}, // 禁用旅行时点干扰（仅测签到+保活同整点）
		ActivityHours:    []int{}, // 禁用活跃时点干扰
		KeepaliveHours:   []int{22},
		TravelDisabled:   true,
		ActivityDisabled: true,
		BlackcatDisabled: true,
	})
	at, kinds := s.nextWake(time.Date(2026, 9, 11, 21, 30, 0, 0, time.Local))
	if want := time.Date(2026, 9, 11, 22, 0, 0, 0, time.Local); !at.Equal(want) {
		t.Errorf("next=%v want %v", at, want)
	}
	if !hasKind(kinds, taskCheckin) || !hasKind(kinds, taskKeepalive) {
		t.Errorf("kinds=%v want checkin+keepalive（同一时刻两任务）", kinds)
	}

	// 22 点过后下一次是次日 09:00，且只含签到（旅行/活跃已禁用）。
	at, kinds = s.nextWake(time.Date(2026, 9, 11, 22, 30, 0, 0, time.Local))
	if want := time.Date(2026, 9, 12, 9, 0, 0, 0, time.Local); !at.Equal(want) {
		t.Errorf("next=%v want %v", at, want)
	}
	if len(kinds) != 1 || kinds[0] != taskCheckin {
		t.Errorf("kinds=%v want [checkin]", kinds)
	}
}

// TestNextWakeNothingScheduled 两类任务全空时返回零值，Run 只等退出信号。
func TestNextWakeNothingScheduled(t *testing.T) {
	s := &Scheduler{cfg: Config{}}
	at, kinds := s.nextWake(time.Now())
	if !at.IsZero() || len(kinds) != 0 {
		t.Errorf("at=%v kinds=%v want zero/nil", at, kinds)
	}
}

// TestNextWakeCheckinDisabled 显式禁用签到后，排程里不再有签到时点（保活照常）。
func TestNextWakeCheckinDisabled(t *testing.T) {
	s := New(Config{CheckinDisabled: true, CheckinHours: []int{9, 21}, KeepaliveHours: []int{22},
		TravelDisabled: true, ActivityDisabled: true})
	at, kinds := s.nextWake(time.Date(2026, 9, 11, 20, 0, 0, 0, time.Local))
	if want := time.Date(2026, 9, 11, 22, 0, 0, 0, time.Local); !at.Equal(want) {
		t.Errorf("next=%v want %v（不应再有 21 点签到）", at, want)
	}
	if len(kinds) != 1 || kinds[0] != taskKeepalive {
		t.Errorf("kinds=%v want [keepalive]", kinds)
	}
}

// TestNextWakeKeepaliveDisabled 显式禁用保活后，排程里不再有保活时点（签到照常）。
func TestNextWakeKeepaliveDisabled(t *testing.T) {
	s := New(Config{KeepaliveDisabled: true, CheckinHours: []int{9, 21}, KeepaliveHours: []int{22},
		TravelDisabled: true, ActivityDisabled: true})
	at, kinds := s.nextWake(time.Date(2026, 9, 11, 20, 0, 0, 0, time.Local))
	if want := time.Date(2026, 9, 11, 21, 0, 0, 0, time.Local); !at.Equal(want) {
		t.Errorf("next=%v want %v（不应再有 22 点保活）", at, want)
	}
	if len(kinds) != 1 || kinds[0] != taskCheckin {
		t.Errorf("kinds=%v want [checkin]", kinds)
	}
}

// TestNextWakeBothDisabledNothingScheduled 五类任务都显式禁用 → 无可唤醒时点。
func TestNextWakeBothDisabledNothingScheduled(t *testing.T) {
	s := New(Config{
		CheckinDisabled:   true,
		TravelDisabled:    true,
		ActivityDisabled:  true,
		KeepaliveDisabled: true,
		BlackcatDisabled:  true,
		CheckinHours:      []int{9, 21},
		KeepaliveHours:    []int{22},
	})
	at, kinds := s.nextWake(time.Now())
	if !at.IsZero() || len(kinds) != 0 {
		t.Errorf("at=%v kinds=%v want zero/nil", at, kinds)
	}
}

// TestRunAllDisabledNoSpinNoCalls 四类任务全禁用：Run 不空转（只等退出信号），
// 且不能触发任何上游请求。
func TestRunAllDisabledNoSpinNoCalls(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "no upstream call expected", 404)
	}))
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	up := &upstream.Client{
		HTTP:          srv.Client(),
		ChatBaseCN:    srv.URL,
		BillingBaseCN: srv.URL,
	}
	s := New(Config{
		Pool:              p,
		Upstream:          up,
		CheckinDisabled:   true,
		TravelDisabled:    true,
		ActivityDisabled:  true,
		KeepaliveDisabled: true,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	s.Run(ctx) // 阻塞到 ctx 取消为止（无时点可等，不构造 timer）
	elapsed := time.Since(start)

	if calls.Load() != 0 {
		t.Errorf("upstream calls=%d want 0（四类全禁用）", calls.Load())
	}
	if elapsed < 200*time.Millisecond {
		t.Errorf("Run returned after %v, before ctx done（不应提前返回）", elapsed)
	}
	if elapsed > 2*time.Second {
		t.Errorf("Run took %v（不应空转/忙等）", elapsed)
	}
}

func hasKind(kinds []taskKind, k taskKind) bool {
	for _, v := range kinds {
		if v == k {
			return true
		}
	}
	return false
}

// fakeUpstream 同时模拟 billing 与 refresh。
type fakeUpstream struct {
	checkinCalls   atomic.Int32
	refreshCalls   atomic.Int32
	travelCalls    atomic.Int32
	resourceRemain int64
	resourceEnd    string
}

func (f *fakeUpstream) server() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/daily-checkin"):
			f.checkinCalls.Add(1)
			w.Write([]byte(`{"code":0,"msg":"ok","data":{}}`))
		case strings.HasSuffix(r.URL.Path, "/get-user-resource"):
			// remain 需 <= size（取数钳 [0,size]：脏数据 remain>size 会被钳到 size
			// ——上游真实数据恒一致，实测 Cycle{17,482,500}）。
			end := ""
			if f.resourceEnd != "" {
				end = `,"CycleEndTime":` + jsonString(f.resourceEnd)
			}
			w.Write([]byte(`{"code":0,"data":{"Response":{"Data":{"Accounts":[{"CycleCapacitySize":1000,"CycleCapacityRemain":` +
				jsonI64(f.resourceRemain) + `,"CycleCapacityUsed":0` + end + `}]}}}}`))
		case strings.HasSuffix(r.URL.Path, "/token/refresh"):
			f.refreshCalls.Add(1)
			w.Write([]byte(`{"code":0,"data":{"accessToken":"new","expiresIn":3600}}`))
		case strings.HasSuffix(r.URL.Path, "/activity/growth/buddy/info"):
			// 已领养（data.buddy 非空）：跳过领养前置，直接进旅行状态查询。
			w.Write([]byte(`{"code":0,"data":{"buddy":{"id":1,"name":"cat"}}}`))
		case strings.HasSuffix(r.URL.Path, "/activity/growth/buddy/travel/status"):
			// daily_limit_reached=true：状态查询计一次调用即止，不发 depart/claim。
			f.travelCalls.Add(1)
			w.Write([]byte(`{"code":0,"data":{"state":"idle","daily_limit_reached":true}}`))
		default:
			http.Error(w, "not found", 404)
		}
	}))
}

func jsonI64(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func jsonString(v string) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestRunCheckinReenablesCoolingAccount(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 500}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999}
	p.Add(a)
	p.Cooldown("u1", pool.CoolHard, time.Hour, "余额不足")

	up := &upstream.Client{
		HTTP:          srv.Client(),
		ChatBaseCN:    srv.URL,
		BillingBaseCN: srv.URL,
	}
	s := New(Config{
		Pool:           p,
		Upstream:       up,
		CheckinHours:   []int{9, 21},
		KeepaliveHours: []int{22},
	})
	s.RunCheckinNow()
	if f.checkinCalls.Load() != 1 {
		t.Errorf("checkin calls=%d", f.checkinCalls.Load())
	}
	st, _ := p.Status("u1")
	if st.Cooling {
		t.Errorf("account should be reenabled after checkin with credits: %+v", st)
	}
	if st.Credits != 500 {
		t.Errorf("credits=%d want 500", st.Credits)
	}
}

func TestRunKeepaliveRefreshesTokens(t *testing.T) {
	f := &fakeUpstream{}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1}
	p.Add(a)

	up := &upstream.Client{
		HTTP:          srv.Client(),
		ChatBaseCN:    srv.URL,
		BillingBaseCN: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	s.RunKeepaliveNow()
	if f.refreshCalls.Load() != 1 {
		t.Errorf("refresh calls=%d", f.refreshCalls.Load())
	}
	if a.AccessToken != "new" {
		t.Errorf("token not updated: %s", a.AccessToken)
	}
}

func TestRunKeepaliveSessionDeadDisables(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(401)
		w.Write([]byte(`{"code":12153,"msg":"Offline user session not found"}`))
	}))
	defer srv.Close()

	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1}
	p.Add(a)

	up := &upstream.Client{
		HTTP:          srv.Client(),
		ChatBaseCN:    srv.URL,
		BillingBaseCN: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	// P0-1：12153 连续 N 次才禁用。前 2 次刷新失败不应杀号（误判防护）。
	s.RunKeepaliveNow()
	if st, _ := p.Status("u1"); st.Disabled {
		t.Fatalf("第 1 次 12153 不应禁用: %+v", st)
	}
	s.RunKeepaliveNow()
	if st, _ := p.Status("u1"); st.Disabled {
		t.Fatalf("第 2 次 12153 不应禁用: %+v", st)
	}
	// 第 3 次连续 12153 → 禁用。
	s.RunKeepaliveNow()
	st, _ := p.Status("u1")
	if !st.Disabled {
		t.Errorf("第 3 次连续 12153 应禁用: %+v", st)
	}
	if st.DisabledReason != "12153 session dead" {
		t.Errorf("disabled_reason=%q want 12153 session dead", st.DisabledReason)
	}
}

// TestRunKeepaliveSessionDeadResetBySuccess 两次 12153 后刷新成功 → 计数清零，
// 再来的 12153 从第 1 次重新计（不会因历史失败被继续追杀）。
func TestRunKeepaliveSessionDeadResetBySuccess(t *testing.T) {
	var fails atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fails.Add(1) == 3 { // 第 3 次（本次调度循环的第二轮）刷新成功
			w.Write([]byte(`{"code":0,"data":{"accessToken":"new","expiresIn":3600}}`))
			return
		}
		w.WriteHeader(401)
		w.Write([]byte(`{"code":12153,"msg":"Offline user session not found"}`))
	}))
	defer srv.Close()

	p := pool.New("")
	a := &auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1}
	p.Add(a)

	up := &upstream.Client{
		HTTP:          srv.Client(),
		ChatBaseCN:    srv.URL,
		BillingBaseCN: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	s.RunKeepaliveNow() // 12153 #1
	s.RunKeepaliveNow() // 12153 #2
	if st, _ := p.Status("u1"); st.Disabled {
		t.Fatalf("precondition: 前 2 次不应禁用: %+v", st)
	}
	s.RunKeepaliveNow() // 刷新成功 → 清计数
	// 接下来连续 2 次 12153：从新计数重新算，仍不应禁用（历史计数已清）。
	s.RunKeepaliveNow() // 12153 #1（新计数）
	s.RunKeepaliveNow() // 12153 #2（新计数）
	if st, _ := p.Status("u1"); st.Disabled {
		t.Fatalf("刷新成功清计数后连续 2 次 12153 不应禁用: %+v", st)
	}
	s.RunKeepaliveNow() // 12153 #3（新计数）→ 禁用
	if st, _ := p.Status("u1"); !st.Disabled {
		t.Fatalf("新计数第 3 次 12153 应禁用: %+v", st)
	}
}

func TestCheckinErrorDoesNotCrash(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		w.Write([]byte(`boom`))
	}))
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	up := &upstream.Client{
		HTTP:          srv.Client(),
		ChatBaseCN:    srv.URL,
		BillingBaseCN: srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	// 不应 panic
	s.RunCheckinNow()
	s.RunKeepaliveNow()
	_ = errors.New("unused")
}

// TestRunBalanceRefreshNowUpdatesCreditsAndRevives 只查余额（不签到）即可更新 credits
// 并解冻余额恢复的冷却账号——面板手动刷新与后台周期任务共用该语义。
func TestRunBalanceRefreshNowUpdatesCreditsAndRevives(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 777}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Add(&auth.Auth{UID: "u2", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Cooldown("u1", pool.CoolHard, time.Hour, "余额不足")
	p.Disable("u2", "manual")

	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})
	s.RunBalanceRefreshNow()

	st, _ := p.Status("u1")
	if st.Cooling || st.Credits != 777 {
		t.Errorf("u1 want revived with credits=777: cooling=%v credits=%d", st.Cooling, st.Credits)
	}
	if f.checkinCalls.Load() != 0 {
		t.Errorf("balance refresh must not checkin, got %d calls", f.checkinCalls.Load())
	}
	// 禁用账号不参与：其 credits 保持 0（未被 UserResource 覆盖解冻）。
	if st2, _ := p.Status("u2"); !st2.Disabled {
		t.Errorf("u2 must stay disabled")
	}
}

// TestNextWakeGrowthSlot growth 排程进候选 + 禁用退场（每日自动执行成长任务队列）。
func TestNextWakeGrowthSlot(t *testing.T) {
	s := New(Config{GrowthHours: []int{1}})
	at, kinds := s.nextWake(time.Date(2026, 9, 27, 0, 10, 0, 0, time.Local))
	hasGrowth := false
	for _, k := range kinds {
		if k == taskGrowth {
			hasGrowth = true
		}
	}
	if !hasGrowth || at.Hour() != 1 || at.Day() != 27 {
		t.Fatalf("growth 槽位: at=%v kinds=%v（期望 09-27 01:00 含 taskGrowth）", at, kinds)
	}
	// 禁用后不进候选（其余 kind 为空 → nextWake 零值返回）
	s2 := New(Config{GrowthHours: []int{1}, GrowthDisabled: true})
	_, kinds2 := s2.nextWake(time.Date(2026, 9, 27, 0, 10, 0, 0, time.Local))
	for _, k := range kinds2 {
		if k == taskGrowth {
			t.Fatal("禁用后 growth 仍在候选")
		}
	}
}

func TestRunBalanceRefreshReplacesExpirySnapshot(t *testing.T) {
	end := time.Now().In(time.FixedZone("CST", 8*3600)).Add(24 * time.Hour).Format("2006-01-02 15:04:05")
	f := &fakeUpstream{resourceRemain: 100, resourceEnd: end}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.SetCreditsDetailed("u1", 999, 999, 999, time.Now().Add(time.Hour), 999)

	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up, ExpiringSoonWindow: 7 * 24 * time.Hour})
	s.RunBalanceRefreshNow()

	st, _ := p.Status("u1")
	if st.Credits != 100 || st.CreditsExpiring != 100 || st.CreditsEarliestRemaining != 100 || st.CreditsEarliestExpiry.IsZero() {
		t.Fatalf("snapshot=%+v", st)
	}

	f.resourceEnd = ""
	s.RunBalanceRefreshNow()
	st, _ = p.Status("u1")
	if st.CreditsExpiring != 0 || st.CreditsEarliestRemaining != 0 || !st.CreditsEarliestExpiry.IsZero() {
		t.Fatalf("zero expiry refresh did not clear snapshot=%+v", st)
	}
}

func TestSetExpiringSoonWindowClearsSnapshot(t *testing.T) {
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.SetCreditsDetailed("u1", 100, 100, 50, time.Now().Add(time.Hour), 50)
	s := New(Config{Pool: p, ExpiringSoonWindow: 7 * 24 * time.Hour})

	s.SetExpiringSoonWindow(24 * time.Hour)
	if got := s.ExpiringSoonWindow(); got != 24*time.Hour {
		t.Fatalf("window=%v want 24h", got)
	}
	st, _ := p.Status("u1")
	if st.CreditsExpiring != 0 || st.CreditsEarliestRemaining != 0 {
		t.Fatalf("window change did not clear snapshot=%+v", st)
	}
}

// ---------------------------------------------------------------------------
// schedule.include_disabled_in_tasks：保号类四任务是否覆盖「已禁用」账号
// ---------------------------------------------------------------------------

// poolWithDisabledAccount 建一个两账号池：u1 可用、u2 被人工禁用（终态）。
func poolWithDisabledAccount() *pool.Pool {
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Add(&auth.Auth{UID: "u2", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Disable("u2", "manual disable (test)")
	return p
}

// TestRunCheckinSkipsDisabledByDefault 缺省（开关未开）下禁用账号不签到——锁定既有行为。
func TestRunCheckinSkipsDisabledByDefault(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 500}
	srv := f.server()
	defer srv.Close()

	p := poolWithDisabledAccount()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up, CheckinHours: []int{9, 21}, KeepaliveHours: []int{22}})

	s.RunCheckinNow()
	if got := f.checkinCalls.Load(); got != 1 {
		t.Errorf("checkin calls=%d want 1（仅 u1；禁用号默认跳过）", got)
	}
}

// TestRunCheckinIncludesDisabledWhenConfigured 开关打开后禁用账号也签到，
// 但**不被解冻**（ReenableIfCredits 对 disabled 是 no-op），且**仍不参与选号**。
func TestRunCheckinIncludesDisabledWhenConfigured(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 500}
	srv := f.server()
	defer srv.Close()

	p := poolWithDisabledAccount()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{
		Pool: p, Upstream: up,
		CheckinHours:           []int{9, 21},
		IncludeDisabledInTasks: true,
	})

	s.RunCheckinNow()
	if got := f.checkinCalls.Load(); got != 2 {
		t.Errorf("checkin calls=%d want 2（u1 + 禁用号 u2）", got)
	}
	if st, _ := p.Status("u2"); !st.Disabled {
		t.Errorf("禁用号签到后不应被自动解冻: %+v", st)
	}
	// 选号侧不受本开关影响：禁用号依旧不可选。
	if got := p.Pick(); got == nil || got.UID != "u1" {
		t.Errorf("选号应仍只给 u1, got %+v", got)
	}
}

// TestRunKeepaliveIncludesDisabledRenewsToken 开关打开后禁用账号也续期 token
// （轮换用法下保持闲置号可用的关键）。
func TestRunKeepaliveIncludesDisabledRenewsToken(t *testing.T) {
	f := &fakeUpstream{}
	srv := f.server()
	defer srv.Close()

	p := poolWithDisabledAccount()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up, IncludeDisabledInTasks: true})

	s.RunKeepaliveNow()
	if got := f.refreshCalls.Load(); got != 2 {
		t.Errorf("refresh calls=%d want 2（含禁用号续期 token）", got)
	}
}

// TestRunBalanceRefreshIncludesDisabledUpdatesCredits 开关打开后禁用账号的积分也被刷新
// （面板据此判断下一个该启用谁），但不会被解冻。
func TestRunBalanceRefreshIncludesDisabledUpdatesCredits(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 700}
	srv := f.server()
	defer srv.Close()

	p := poolWithDisabledAccount()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up, IncludeDisabledInTasks: true})

	s.RunBalanceRefreshNow()
	st, _ := p.Status("u2")
	if st.Credits != 700 {
		t.Errorf("禁用号 credits=%d want 700（余额刷新应覆盖禁用号）", st.Credits)
	}
	if !st.Disabled {
		t.Errorf("余额刷新不得解冻禁用号: %+v", st)
	}
}

// TestSetIncludeDisabledInTasksHot setter 热更新立即生效（面板保存配置走这条路径）。
func TestSetIncludeDisabledInTasksHot(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 500}
	srv := f.server()
	defer srv.Close()

	p := poolWithDisabledAccount()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})

	s.RunCheckinNow()
	if got := f.checkinCalls.Load(); got != 1 {
		t.Fatalf("前置：缺省应只签 1 个，got %d", got)
	}

	s.SetIncludeDisabledInTasks(true)
	s.RunCheckinNow()
	if got := f.checkinCalls.Load(); got != 3 {
		t.Errorf("热更新后 checkin calls=%d want 3（1 + u1 + u2）", got)
	}
}

// TestPausedAccountStillRunsKeepaliveTasks 暂停选号的账号**照常参与**保号任务
// （签到 / 保活 / 余额刷新）——这是「暂停选号」与「禁用」的核心区别，也是本功能
// 的存在理由：轮换用法下让位的号仍需养着，否则积分断档、token 过期要重新登录。
// 注意：**不开** IncludeDisabledInTasks——paused 不依赖那个全局开关。
func TestPausedAccountStillRunsKeepaliveTasks(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 700}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Add(&auth.Auth{UID: "u2", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	if !p.Pause("u2") {
		t.Fatal("Pause 失败")
	}
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up}) // 有意不设 IncludeDisabledInTasks

	s.RunCheckinNow()
	if got := f.checkinCalls.Load(); got != 2 {
		t.Errorf("checkin calls=%d want 2（暂停号也签到，且无需全局开关）", got)
	}
	s.RunKeepaliveNow()
	if got := f.refreshCalls.Load(); got != 2 {
		t.Errorf("refresh calls=%d want 2（暂停号也续期 token）", got)
	}
	s.RunBalanceRefreshNow()
	if st, _ := p.Status("u2"); st.Credits != 700 {
		t.Errorf("暂停号 credits=%d want 700（余额刷新应覆盖）", st.Credits)
	}
	// 保号任务不得改变暂停状态（签到解冻的是冷却，不是 paused）
	if st, _ := p.Status("u2"); !st.Paused {
		t.Errorf("保号任务后暂停状态应保持: %+v", st)
	}
	// 选号侧始终排除暂停号
	if got := p.Pick(); got == nil || got.UID != "u1" {
		t.Errorf("选号应只给 u1, got %+v", got)
	}
}

// TestPausedVsDisabledTaskParticipation 固化二者对比：都退出选号，但禁用号默认
// 跳过保号（除非开 include_disabled_in_tasks），暂停号**无条件**参与。
func TestPausedVsDisabledTaskParticipation(t *testing.T) {
	f := &fakeUpstream{resourceRemain: 700}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Add(&auth.Auth{UID: "u2", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Add(&auth.Auth{UID: "u3", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Pause("u2")
	p.Disable("u3", "manual disable (test)")

	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up}) // 全局开关有意保持关闭

	s.RunCheckinNow()
	// u1（正常）+ u2（暂停）签到；u3（禁用）跳过 ⇒ 2 次
	if got := f.checkinCalls.Load(); got != 2 {
		t.Errorf("checkin calls=%d want 2（正常 + 暂停参与；禁用跳过）", got)
	}
}


// TestPausedStillTravels 暂停号照常跑旅行：旅行是纯 RPC（状态/派出/领奖 +
// 领养前置上报），不发模型对话，与「让位防风控」不冲突——唯一被跳过的
// 对话类任务只有夜猫子（RunNightChats 真实 ChatStream）。
func TestPausedStillTravels(t *testing.T) {
	f := &fakeUpstream{}
	srv := f.server()
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Add(&auth.Auth{UID: "u2", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.Pause("u2")
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})

	s.RunTravelNow()
	if got := f.travelCalls.Load(); got != 2 {
		t.Errorf("travel status calls=%d want 2（u1 + 暂停号 u2 照常旅行）", got)
	}
}

// ---------------------------------------------------------------------------
// 保活安全化：临期闸门 / 账号间隔 / 429 熔断
// ---------------------------------------------------------------------------

// zeroKeepaliveGap 把实例的自动/手动保活账号间隔置 0（测试不真睡），仅本实例生效。
func zeroKeepaliveGap(t *testing.T, s *Scheduler) {
	t.Helper()
	s.keepaliveGapFn = func() time.Duration { return 0 }
	s.keepaliveManualGapFn = func() time.Duration { return 0 }
}

// TestRunKeepalive429CircuitBreaker 保活遇 429 立即熔断：本轮终止、后续账号零调用，
// 且不写 Pool.Cooldown（健康聊天号不受影响、已有模型级冷却不被擦除）。
func TestRunKeepalive429CircuitBreaker(t *testing.T) {
	var mu sync.Mutex
	calls := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rt := r.Header.Get("X-Refresh-Token")
		mu.Lock()
		calls[rt]++
		mu.Unlock()
		switch rt {
		case "rt-u1", "rt-u2":
			w.Write([]byte(`{"code":0,"data":{"accessToken":"new-` + rt + `","expiresIn":3600}}`))
		case "rt-u3":
			w.Header().Set("Retry-After", "600")
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(`{"code":11000,"msg":"too many requests"}`))
		default:
			w.Write([]byte(`{"code":0,"data":{"accessToken":"new-` + rt + `","expiresIn":3600}}`))
		}
	}))
	defer srv.Close()

	p := pool.New("")
	for _, uid := range []string{"u1", "u2", "u3", "u4", "u5"} {
		p.Add(&auth.Auth{UID: uid, AccessToken: "old", RefreshToken: "rt-" + uid, ExpiresAt: 1})
	}
	// u3 预先带 6004 模型级冷却：429 熔断不得写账号级冷却把它擦掉。
	p.CooldownSoftForModel("u3", time.Minute, time.Now().Add(time.Hour), "glm-5.3", "6004 model rate limit")
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})
	zeroKeepaliveGap(t, s)
	s.runKeepalive(context.Background(), false)

	mu.Lock()
	defer mu.Unlock()
	if calls["rt-u1"] != 1 || calls["rt-u2"] != 1 || calls["rt-u3"] != 1 {
		t.Errorf("前 3 个号应各刷新一次: calls=%v", calls)
	}
	if calls["rt-u4"] != 0 || calls["rt-u5"] != 0 {
		t.Errorf("429 后剩余账号必须零调用（提前 return）: calls=%v", calls)
	}
	st, _ := p.Status("u3")
	if st.Cooling || st.Disabled {
		t.Errorf("429 熔断不得写入账号级聊天冷却/禁用: %+v", st)
	}
	foundModel := false
	for _, m := range st.RateLimitedModels {
		if m.Model == "glm-5.3" {
			foundModel = true
		}
	}
	if !foundModel {
		t.Errorf("u3 既有 glm-5.3 模型级冷却应保留: %+v", st.RateLimitedModels)
	}
	for _, uid := range []string{"u1", "u2"} {
		if st, _ := p.Status(uid); st.Cooling || st.Disabled {
			t.Errorf("%s 刷新成功后不应冷却/禁用: %+v", uid, st)
		}
	}
}

// TestRunKeepaliveExpiryGate 默认窗口 0（不裁剪）时自动排程全量刷；显式配置
// KeepaliveRefreshWindow=24h 时才只刷临期/到期未知账号；手动 RunKeepaliveNow
// 不受窗口限制。
func TestRunKeepaliveExpiryGate(t *testing.T) {
	newCase := func(t *testing.T, window time.Duration) (*Scheduler, func() map[string]int) {
		t.Helper()
		var mu sync.Mutex
		calls := map[string]int{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rt := r.Header.Get("X-Refresh-Token")
			mu.Lock()
			calls[rt]++
			mu.Unlock()
			w.Write([]byte(`{"code":0,"data":{"accessToken":"new","expiresIn":3600}}`))
		}))
		t.Cleanup(srv.Close)

		now := time.Now()
		p := pool.New("")
		p.Add(&auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt-far", ExpiresAt: now.Add(50 * 24 * time.Hour).Unix()})
		p.Add(&auth.Auth{UID: "u2", AccessToken: "old", RefreshToken: "rt-near", ExpiresAt: now.Add(time.Hour).Unix()})
		p.Add(&auth.Auth{UID: "u3", AccessToken: "old", RefreshToken: "rt-unknown", ExpiresAt: 0})
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		s := New(Config{Pool: p, Upstream: up, KeepaliveRefreshWindow: window})
		zeroKeepaliveGap(t, s)
		snapshot := func() map[string]int {
			mu.Lock()
			defer mu.Unlock()
			out := make(map[string]int, len(calls))
			for k, v := range calls {
				out[k] = v
			}
			return out
		}
		return s, snapshot
	}

	t.Run("默认窗口 0 全量刷", func(t *testing.T) {
		s, calls := newCase(t, 0)
		s.runKeepalive(context.Background(), false)
		got := calls()
		if got["rt-far"] != 1 || got["rt-near"] != 1 || got["rt-unknown"] != 1 {
			t.Errorf("默认窗口 0 自动保活应全量刷新: calls=%v", got)
		}
	})

	t.Run("显式 24h 窗口只刷临期", func(t *testing.T) {
		s, calls := newCase(t, 24*time.Hour)
		s.runKeepalive(context.Background(), false)
		got := calls()
		if got["rt-far"] != 0 {
			t.Errorf("50d 账号在 24h 窗口外应跳过: calls=%v", got)
		}
		if got["rt-near"] != 1 || got["rt-unknown"] != 1 {
			t.Errorf("临期（1h）与到期时间未知（0）账号应各刷一次: calls=%v", got)
		}
		s.RunKeepaliveNow() // 手动路径忽略窗口，全量强刷
		got = calls()
		if got["rt-far"] != 1 || got["rt-near"] != 2 || got["rt-unknown"] != 2 {
			t.Errorf("手动 RunKeepaliveNow 应全量强刷: calls=%v", got)
		}
	})
}

// TestKeepaliveRefreshWindowDefault 默认窗口 0 = 不裁剪（全量滚动刷），显式配置透传。
func TestKeepaliveRefreshWindowDefault(t *testing.T) {
	if got := New(Config{}).keepaliveRefreshWindow(); got != 0 {
		t.Errorf("default window=%v want 0 (full refresh)", got)
	}
	if got := New(Config{KeepaliveRefreshWindow: 2 * time.Hour}).keepaliveRefreshWindow(); got != 2*time.Hour {
		t.Errorf("custom window=%v want 2h", got)
	}
}

// TestRunKeepaliveTransientErrorContinuesWithoutChatCooldown 非 429 非 12153 失败（5xx）
// 只记日志继续下一个账号，不写 Pool.Cooldown：健康聊天号不受影响，已有 6004 模型级
// 冷却保留。
func TestRunKeepaliveTransientErrorContinuesWithoutChatCooldown(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("X-Refresh-Token") == "rt-bad" {
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`boom`))
			return
		}
		w.Write([]byte(`{"code":0,"data":{"accessToken":"new","expiresIn":3600}}`))
	}))
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt-bad", ExpiresAt: 1})
	p.Add(&auth.Auth{UID: "u2", AccessToken: "old", RefreshToken: "rt-ok", ExpiresAt: 1})
	// u1 预先带 6004 模型级冷却：保活失败不得写账号级冷却把它擦掉。
	p.CooldownSoftForModel("u1", time.Minute, time.Now().Add(time.Hour), "glm-5.3", "6004 model rate limit")
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})
	zeroKeepaliveGap(t, s)
	s.runKeepalive(context.Background(), false)

	if calls.Load() != 2 {
		t.Errorf("瞬时失败后应继续下一个账号: calls=%d", calls.Load())
	}
	for _, uid := range []string{"u1", "u2"} {
		st, _ := p.Status(uid)
		if st.Cooling || st.Disabled {
			t.Errorf("%s 保活失败/成功都不应写入账号级冷却: %+v", uid, st)
		}
	}
	st, _ := p.Status("u1")
	foundModel := false
	for _, m := range st.RateLimitedModels {
		if m.Model == "glm-5.3" {
			foundModel = true
		}
	}
	if !foundModel {
		t.Errorf("u1 既有 glm-5.3 模型级冷却应保留: %+v", st.RateLimitedModels)
	}
	if got := p.ServableForModelRealm("glm-5.3", ""); got != 1 {
		t.Errorf("glm-5.3 应只剩 u2 可用（u1 模型冷却保留）: got=%d want 1", got)
	}
	if got := p.ServableForModelRealm("kimi-k2", ""); got != 2 {
		t.Errorf("两个账号对其他模型都应可用（无账号级冷却）: got=%d want 2", got)
	}
}

// TestRunKeepaliveAutoSkipsWhenPreviousRoundRunning 自动排程与在跑轮次叠加时跳过本轮
// （TryLock 失败直接返回，不打上游）。
func TestRunKeepaliveAutoSkipsWhenPreviousRoundRunning(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Write([]byte(`{"code":0,"data":{"accessToken":"new","expiresIn":3600}}`))
	}))
	defer srv.Close()
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "old", RefreshToken: "rt", ExpiresAt: 1})
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})
	zeroKeepaliveGap(t, s)

	s.keepaliveMu.Lock()
	s.runKeepalive(context.Background(), false) // TryLock 失败：应直接返回
	s.keepaliveMu.Unlock()
	if calls.Load() != 0 {
		t.Errorf("上一轮未结束时自动保活应跳过: calls=%d", calls.Load())
	}
}

// TestRunKeepaliveStopsOnContextCancel 自动保活在账号间隔等待中遇 ctx 取消立即收尾，
// 剩余账号不再刷新（优雅停机不等 2s~5s 间隔睡满）。
func TestRunKeepaliveStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		cancel() // 第 1 个号刷新完成即取消 ctx
		w.Write([]byte(`{"code":0,"data":{"accessToken":"new","expiresIn":3600}}`))
	}))
	defer srv.Close()
	p := pool.New("")
	for _, uid := range []string{"u1", "u2", "u3"} {
		p.Add(&auth.Auth{UID: uid, AccessToken: "old", RefreshToken: "rt-" + uid, ExpiresAt: 1})
	}
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})
	s.keepaliveGapFn = func() time.Duration { return time.Hour } // 未响应取消会卡住
	s.runKeepalive(ctx, false)
	if calls.Load() != 1 {
		t.Errorf("ctx 取消后应停止刷新剩余账号: calls=%d want 1", calls.Load())
	}
}

// ---------------------------------------------------------------------------
// 每日上午随机签到 + 新增个人账号立即尝试
// ---------------------------------------------------------------------------

// randomCheckinMock 模拟上游：记录 daily-checkin 调用次数与 X-User-Id；
// 其余端点（余额/连登管家等）一律返回成功信封，避免后台 streak 产生噪音。
type randomCheckinMock struct {
	mu            sync.Mutex
	checkinCalls  int
	checkinUIDs   []string
	resourceCalls int
	streakCalls   int
	handler       func(call int) (int, string)
}

func (m *randomCheckinMock) server() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/daily-checkin"):
			m.mu.Lock()
			m.checkinCalls++
			call := m.checkinCalls
			m.checkinUIDs = append(m.checkinUIDs, r.Header.Get("X-User-Id"))
			h := m.handler
			m.mu.Unlock()
			if h != nil {
				code, body := h(call)
				w.WriteHeader(code)
				_, _ = w.Write([]byte(body))
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{}}`))
		case strings.HasSuffix(r.URL.Path, "/get-user-resource"):
			m.mu.Lock()
			m.resourceCalls++
			m.mu.Unlock()
			_, _ = w.Write([]byte(`{"code":0,"data":{"Response":{"Data":{"Accounts":[{"CycleCapacitySize":1000,"CycleCapacityRemain":500,"CycleCapacityUsed":0}]}}}}`))
		case strings.HasSuffix(r.URL.Path, "/activity/growth/streak"):
			m.mu.Lock()
			m.streakCalls++
			m.mu.Unlock()
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{"streak":{"days":1}}}`))
		default:
			_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{}}`))
		}
	}))
}

func (m *randomCheckinMock) calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.checkinCalls
}

func (m *randomCheckinMock) resources() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.resourceCalls
}

func (m *randomCheckinMock) streaks() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.streakCalls
}

func (m *randomCheckinMock) uids() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, len(m.checkinUIDs))
	copy(out, m.checkinUIDs)
	return out
}

func randomCheckinTestTime(h, m, s int) time.Time {
	return time.Date(2026, 12, 30, h, m, s, 0, checkinCST)
}

func waitForScheduler(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

func newRandomCheckinTestScheduler(t *testing.T, p *pool.Pool, up *upstream.Client, stateFile string, nowFn func() time.Time) *Scheduler {
	t.Helper()
	s := New(Config{
		Pool:                 p,
		Upstream:             up,
		CheckinRandomEnabled: true,
		CheckinStateFile:     stateFile,
	})
	s.randomCheckin.nowFn = nowFn
	s.randomCheckin.tickEvery = 20 * time.Millisecond
	s.randomCheckin.staggerStep = 0
	s.randomCheckin.gapFn = func(min, max time.Duration) time.Duration { return 0 }
	return s
}

func readCheckinStateFile(t *testing.T, path string) checkinStateFile {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read state file: %v", err)
	}
	var doc checkinStateFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse state file: %v", err)
	}
	return doc
}

func randomCheckinEntry(s *Scheduler, uid string) (checkinEntry, bool) {
	s.randomCheckin.mu.Lock()
	defer s.randomCheckin.mu.Unlock()
	e, ok := s.randomCheckin.accounts[uid]
	if !ok || e == nil {
		return checkinEntry{}, false
	}
	return *e, true
}

func randomCheckinStreakDone(s *Scheduler) bool {
	s.randomCheckin.mu.Lock()
	defer s.randomCheckin.mu.Unlock()
	return s.randomCheckin.streakDone
}

// TestCheckinRandomPlanWindowAndReloadStable 计划窗口 [08:00,09:30) / 补试窗口 [09:30,10:00)
// 边界正确，且同日重载状态文件不重摇 PlanAt/RetryAt。
func TestCheckinRandomPlanWindowAndReloadStable(t *testing.T) {
	fixedNow := randomCheckinTestTime(7, 0, 0)
	stateFile := filepath.Join(t.TempDir(), "checkin-random.json")
	p := pool.New("")
	for i := 0; i < 30; i++ {
		p.Add(&auth.Auth{UID: fmt.Sprintf("u%02d", i), AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	}
	mock := &randomCheckinMock{}
	srv := mock.server()
	defer srv.Close()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := newRandomCheckinTestScheduler(t, p, up, stateFile, func() time.Time { return fixedNow })
	s.randomCheckin.tick(context.Background(), s)

	doc := readCheckinStateFile(t, stateFile)
	if doc.Date != "2026-12-30" {
		t.Fatalf("date=%q want 2026-12-30", doc.Date)
	}
	if len(doc.Accounts) != 30 {
		t.Fatalf("accounts=%d want 30", len(doc.Accounts))
	}
	planStart, planEnd, retryStart, retryEnd := checkinDayWindow(fixedNow)
	orig := make(map[string][2]int64, len(doc.Accounts))
	for uid, e := range doc.Accounts {
		if e.Status != checkinStatusPending || e.Attempts != 0 {
			t.Errorf("%s status=%q attempts=%d want pending/0", uid, e.Status, e.Attempts)
		}
		if e.PlanAt < planStart.Unix() || e.PlanAt >= planEnd.Unix() {
			t.Errorf("%s plan_at=%d want [%d,%d)", uid, e.PlanAt, planStart.Unix(), planEnd.Unix())
		}
		if e.RetryAt < retryStart.Unix() || e.RetryAt >= retryEnd.Unix() {
			t.Errorf("%s retry_at=%d want [%d,%d)", uid, e.RetryAt, retryStart.Unix(), retryEnd.Unix())
		}
		orig[uid] = [2]int64{e.PlanAt, e.RetryAt}
	}

	// 随机源取上/下界：PlanAt 恰为 08:00:00 / 09:29:59，RetryAt 恰为 09:30:00 / 09:59:59。
	edge := New(Config{CheckinRandomEnabled: true})
	edge.randomCheckin.randInt64N = func(n int64) int64 { return 0 }
	low := edge.randomCheckin.newEntryLocked(fixedNow)
	if low.PlanAt != planStart.Unix() || low.RetryAt != retryStart.Unix() {
		t.Errorf("lower bound plan=%d retry=%d want %d/%d", low.PlanAt, low.RetryAt, planStart.Unix(), retryStart.Unix())
	}
	edge.randomCheckin.randInt64N = func(n int64) int64 { return n - 1 }
	high := edge.randomCheckin.newEntryLocked(fixedNow)
	if high.PlanAt != planEnd.Unix()-1 || high.RetryAt != retryEnd.Unix()-1 {
		t.Errorf("upper bound plan=%d retry=%d want %d/%d", high.PlanAt, high.RetryAt, planEnd.Unix()-1, retryEnd.Unix()-1)
	}

	// 同日重载状态文件：PlanAt/RetryAt 原样保留（重启不重摇）。
	p2 := pool.New("")
	for i := 0; i < 30; i++ {
		p2.Add(&auth.Auth{UID: fmt.Sprintf("u%02d", i), AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	}
	reloadNow := randomCheckinTestTime(7, 30, 0)
	s2 := newRandomCheckinTestScheduler(t, p2, up, stateFile, func() time.Time { return reloadNow })
	s2.randomCheckin.tick(context.Background(), s2)
	doc2 := readCheckinStateFile(t, stateFile)
	for uid, want := range orig {
		e := doc2.Accounts[uid]
		if e == nil {
			t.Fatalf("%s missing after reload", uid)
		}
		if e.PlanAt != want[0] || e.RetryAt != want[1] {
			t.Errorf("%s plan/retry changed after reload: got %d/%d want %d/%d", uid, e.PlanAt, e.RetryAt, want[0], want[1])
		}
	}
}

// TestNextWakeCheckinRandomEnabled 随机模式开启时整点 taskCheckin 不排程；关闭时恢复；
// SetCheckinRandomEnabled 热切换立即反映到 nextWake。
func TestNextWakeCheckinRandomEnabled(t *testing.T) {
	s := New(Config{
		CheckinHours:         []int{9},
		KeepaliveHours:       []int{22},
		TravelDisabled:       true,
		ActivityDisabled:     true,
		BlackcatDisabled:     true,
		GrowthDisabled:       true,
		CheckinRandomEnabled: true,
	})
	now := time.Date(2026, 12, 30, 8, 0, 0, 0, time.Local)
	at, kinds := s.nextWake(now)
	if hasKind(kinds, taskCheckin) {
		t.Errorf("random enabled must not schedule taskCheckin: kinds=%v", kinds)
	}
	if want := time.Date(2026, 12, 30, 22, 0, 0, 0, time.Local); !at.Equal(want) || len(kinds) != 1 || kinds[0] != taskKeepalive {
		t.Errorf("nextWake=%v kinds=%v want %v [keepalive]", at, kinds, want)
	}
	s.SetCheckinRandomEnabled(false)
	at, kinds = s.nextWake(now)
	if want := time.Date(2026, 12, 30, 9, 0, 0, 0, time.Local); !at.Equal(want) || !hasKind(kinds, taskCheckin) {
		t.Errorf("random disabled: nextWake=%v kinds=%v want %v with taskCheckin", at, kinds, want)
	}
	s.SetCheckinRandomEnabled(true)
	_, kinds = s.nextWake(now)
	if hasKind(kinds, taskCheckin) {
		t.Errorf("re-enabled random must remove taskCheckin again: kinds=%v", kinds)
	}
}

// TestRandomCheckinTriggersAtPlanAndDedup 到点触发一次、池 CheckinDone 置位、
// 后续 tick 不重复请求；上游「今天已签到」幂等拒绝同样算成功且不再重试。
func TestRandomCheckinTriggersAtPlanAndDedup(t *testing.T) {
	cases := []struct {
		name            string
		body            string
		wantMsgContains string
	}{
		{"success", `{"code":0,"msg":"ok","data":{}}`, "签到成功"},
		{"already", `{"code":10001,"msg":"今天已签到"}`, "已签到"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := pool.New("")
			p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
			mock := &randomCheckinMock{}
			mock.handler = func(call int) (int, string) { return http.StatusOK, tc.body }
			srv := mock.server()
			defer srv.Close()
			up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
			pre := randomCheckinTestTime(7, 0, 0)
			now := randomCheckinTestTime(8, 15, 0)
			s := newRandomCheckinTestScheduler(t, p, up, "", func() time.Time { return pre })
			s.randomCheckin.tick(context.Background(), s)
			s.randomCheckin.nowFn = func() time.Time { return now }
			s.randomCheckin.mu.Lock()
			s.randomCheckin.accounts["u1"].PlanAt = now.Unix() - 1
			s.randomCheckin.mu.Unlock()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go s.StartRandomCheckin(ctx)
			if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == 1 }) {
				t.Fatalf("daily-checkin calls=%d want 1", mock.calls())
			}
			if !waitForScheduler(t, time.Second, func() bool {
				st, _ := p.Status("u1")
				return st.CheckinDone
			}) {
				t.Fatal("pool CheckinDone should be true")
			}
			if !waitForScheduler(t, time.Second, func() bool {
				e, ok := randomCheckinEntry(s, "u1")
				return ok && e.Status == checkinStatusSuccess && e.Attempts == 1
			}) {
				e, _ := randomCheckinEntry(s, "u1")
				t.Fatalf("entry=%+v want success attempts=1", e)
			}
			time.Sleep(120 * time.Millisecond)
			if got := mock.calls(); got != 1 {
				t.Errorf("duplicate checkin requests: calls=%d want 1", got)
			}
			e, _ := randomCheckinEntry(s, "u1")
			if !strings.Contains(e.Message, tc.wantMsgContains) {
				t.Errorf("message=%q want contains %q", e.Message, tc.wantMsgContains)
			}
			if uids := mock.uids(); len(uids) != 1 || uids[0] != "u1" {
				t.Errorf("called uids=%v want [u1]", uids)
			}
		})
	}
}

// TestRandomCheckinSkipsEnterpriseAccounts 企业号不生成随机计划、不触发立即尝试，
// 个人号对照正常触发。
func TestRandomCheckinSkipsEnterpriseAccounts(t *testing.T) {
	p := pool.New("")
	aEnt := &auth.Auth{UID: "ent1", AccessToken: "at-ent", RefreshToken: "rt-ent", ExpiresAt: 9999999999, EnterpriseID: "ent-1"}
	p.Add(aEnt)
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at-u1", RefreshToken: "rt-u1", ExpiresAt: 9999999999})
	mock := &randomCheckinMock{}
	srv := mock.server()
	defer srv.Close()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	now := randomCheckinTestTime(7, 0, 0)
	s := newRandomCheckinTestScheduler(t, p, up, "", func() time.Time { return now })
	s.randomCheckin.tick(context.Background(), s)
	if _, ok := randomCheckinEntry(s, "ent1"); ok {
		t.Error("enterprise account must not get random plan entry")
	}
	if _, ok := randomCheckinEntry(s, "u1"); !ok {
		t.Fatal("personal account should get plan entry")
	}
	s.NoteAddedPersonalAccount("ent1", aEnt)
	time.Sleep(80 * time.Millisecond)
	if got := mock.calls(); got != 0 {
		t.Errorf("enterprise immediate attempt must not call upstream: calls=%d", got)
	}
	if _, ok := randomCheckinEntry(s, "ent1"); ok {
		t.Error("enterprise immediate attempt must not create entry")
	}

	// 个人号到期可正常触发，证明链路本身有效。
	dueNow := randomCheckinTestTime(8, 15, 0)
	s.randomCheckin.nowFn = func() time.Time { return dueNow }
	s.randomCheckin.mu.Lock()
	s.randomCheckin.accounts["u1"].PlanAt = dueNow.Unix() - 1
	s.randomCheckin.mu.Unlock()
	s.randomCheckin.tick(context.Background(), s)
	if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == 1 }) {
		t.Fatalf("personal account should trigger: calls=%d", mock.calls())
	}
	if !waitForScheduler(t, time.Second, func() bool {
		e, ok := randomCheckinEntry(s, "u1")
		return ok && e.Status == checkinStatusSuccess
	}) {
		t.Fatal("personal account checkin did not finish")
	}
	if uids := mock.uids(); len(uids) != 1 || uids[0] != "u1" {
		t.Errorf("called uids=%v want [u1] (enterprise skipped)", uids)
	}
}

// TestNoteAddedPersonalAccountImmediate 新增个人账号在非上午时段立即触发；重复调用、
// 已签到、CheckinDisabled 均不重复发请求；立即尝试失败后同日再次登记不轰炸。
func TestNoteAddedPersonalAccountImmediate(t *testing.T) {
	t.Run("非上午时段立即触发且重复调用只打一次", func(t *testing.T) {
		p := pool.New("")
		a := &auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999}
		p.Add(a)
		mock := &randomCheckinMock{}
		srv := mock.server()
		defer srv.Close()
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(0, 10, 0)
		s := newRandomCheckinTestScheduler(t, p, up, filepath.Join(t.TempDir(), "checkin-random.json"), func() time.Time { return now })
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go s.StartRandomCheckin(ctx)
		s.NoteAddedPersonalAccount("u1", a)
		if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == 1 }) {
			t.Fatalf("immediate checkin calls=%d want 1", mock.calls())
		}
		if !waitForScheduler(t, time.Second, func() bool {
			st, _ := p.Status("u1")
			return st.CheckinDone
		}) {
			t.Fatal("CheckinDone should be true")
		}
		e, ok := randomCheckinEntry(s, "u1")
		if !ok || e.Status != checkinStatusSuccess || !e.AddedTried || e.Attempts != 1 {
			t.Fatalf("entry=%+v want success/added_tried/attempts=1", e)
		}
		s.NoteAddedPersonalAccount("u1", a)
		time.Sleep(120 * time.Millisecond)
		if got := mock.calls(); got != 1 {
			t.Errorf("duplicate NoteAddedPersonalAccount triggered calls=%d want 1", got)
		}
	})

	t.Run("未启动循环时兜底直接执行", func(t *testing.T) {
		p := pool.New("")
		a := &auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999}
		p.Add(a)
		mock := &randomCheckinMock{}
		srv := mock.server()
		defer srv.Close()
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(14, 0, 0)
		s := newRandomCheckinTestScheduler(t, p, up, "", func() time.Time { return now })
		s.NoteAddedPersonalAccount("u1", a)
		if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == 1 }) {
			t.Fatalf("fallback immediate checkin calls=%d want 1", mock.calls())
		}
		if !waitForScheduler(t, time.Second, func() bool {
			e, ok := randomCheckinEntry(s, "u1")
			return ok && e.Status == checkinStatusSuccess
		}) {
			e, _ := randomCheckinEntry(s, "u1")
			t.Fatalf("entry=%+v want success", e)
		}
	})

	t.Run("今日已签到不重复请求", func(t *testing.T) {
		p := pool.New("")
		a := &auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999}
		p.Add(a)
		p.NoteCheckinDone("u1")
		mock := &randomCheckinMock{}
		srv := mock.server()
		defer srv.Close()
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(0, 10, 0)
		s := newRandomCheckinTestScheduler(t, p, up, "", func() time.Time { return now })
		s.NoteAddedPersonalAccount("u1", a)
		time.Sleep(100 * time.Millisecond)
		if got := mock.calls(); got != 0 {
			t.Errorf("already checked-in account must not call upstream: calls=%d", got)
		}
		e, ok := randomCheckinEntry(s, "u1")
		if !ok || e.Status != checkinStatusSuccess {
			t.Fatalf("entry=%+v want success", e)
		}
	})

	t.Run("CheckinDisabled 跳过签到但仍刷余额", func(t *testing.T) {
		p := pool.New("")
		a := &auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999}
		p.Add(a)
		mock := &randomCheckinMock{}
		srv := mock.server()
		defer srv.Close()
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(0, 10, 0)
		s := New(Config{
			Pool:                 p,
			Upstream:             up,
			CheckinDisabled:      true,
			CheckinRandomEnabled: true,
		})
		s.randomCheckin.nowFn = func() time.Time { return now }
		s.NoteAddedPersonalAccount("u1", a)
		if !waitForScheduler(t, 2*time.Second, func() bool { return mock.resources() == 1 }) {
			t.Fatalf("CheckinDisabled should refresh balance once: resources=%d", mock.resources())
		}
		time.Sleep(80 * time.Millisecond)
		if got := mock.calls(); got != 0 {
			t.Errorf("CheckinDisabled must suppress DailyCheckin: calls=%d", got)
		}
		if got := mock.resources(); got != 1 {
			t.Errorf("duplicate registration must not refresh twice: resources=%d want 1", got)
		}
		st, _ := p.Status("u1")
		if st.CheckinDone {
			t.Error("CheckinDisabled must not mark CheckinDone")
		}
		if st.Credits != 500 {
			t.Errorf("balance refresh not applied: credits=%d want 500", st.Credits)
		}
		e, ok := randomCheckinEntry(s, "u1")
		if !ok || e.Status != checkinStatusPending {
			t.Fatalf("CheckinDisabled must not change entry checkin status: entry=%+v ok=%v", e, ok)
		}
		if e.AddedTried {
			t.Fatalf("CheckinDisabled must not consume AddedTried: entry=%+v", e)
		}
		if !e.AddedBalanceOnly {
			t.Fatalf("CheckinDisabled should set AddedBalanceOnly: entry=%+v", e)
		}
		// 禁用期间重复登记：AddedBalanceOnly 去重，不再刷余额。
		s.NoteAddedPersonalAccount("u1", a)
		time.Sleep(80 * time.Millisecond)
		if got := mock.resources(); got != 1 {
			t.Errorf("repeat NoteAddedPersonalAccount refreshed balance again: resources=%d want 1", got)
		}
		if got := mock.calls(); got != 0 {
			t.Errorf("CheckinDisabled repeat must not call DailyCheckin: calls=%d", got)
		}

		// 热打开签到后再次添加该号：不得被禁用期的登记拦住，应触发新增立即签到。
		s.Reconfigure(nil, nil, nil, nil, nil, nil, false, false, false, false, false, false)
		s.NoteAddedPersonalAccount("u1", a)
		if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == 1 }) {
			t.Fatalf("re-enabled checkin should trigger immediate DailyCheckin: calls=%d want 1", mock.calls())
		}
		if !waitForScheduler(t, 2*time.Second, func() bool {
			st, _ := p.Status("u1")
			return st.CheckinDone
		}) {
			t.Fatal("re-enabled immediate checkin should mark CheckinDone")
		}
		if !waitForScheduler(t, time.Second, func() bool { return mock.resources() >= 2 }) {
			t.Errorf("re-enabled immediate checkin should refresh balance too: resources=%d", mock.resources())
		}
		e, _ = randomCheckinEntry(s, "u1")
		if !e.AddedTried || e.Status != checkinStatusSuccess || e.Attempts != 1 {
			t.Fatalf("entry after re-enable=%+v want added_tried/success/attempts=1", e)
		}
	})

	t.Run("立即尝试失败后重复登记不轰炸", func(t *testing.T) {
		p := pool.New("")
		a := &auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999}
		p.Add(a)
		mock := &randomCheckinMock{}
		mock.handler = func(call int) (int, string) {
			return http.StatusOK, `{"code":50001,"msg":"busy"}`
		}
		srv := mock.server()
		defer srv.Close()
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(0, 10, 0)
		s := newRandomCheckinTestScheduler(t, p, up, filepath.Join(t.TempDir(), "checkin-random.json"), func() time.Time { return now })
		s.NoteAddedPersonalAccount("u1", a)
		s.NoteAddedPersonalAccount("u1", a)
		if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == 1 }) {
			t.Fatalf("immediate attempt calls=%d want 1", mock.calls())
		}
		if !waitForScheduler(t, time.Second, func() bool {
			e, ok := randomCheckinEntry(s, "u1")
			return ok && e.Status == checkinStatusFailed && e.Attempts == 1
		}) {
			e, _ := randomCheckinEntry(s, "u1")
			t.Fatalf("entry=%+v want failed/attempts=1", e)
		}
		time.Sleep(100 * time.Millisecond)
		if got := mock.calls(); got != 1 {
			t.Errorf("duplicate registration caused extra calls=%d want 1", got)
		}
		e, _ := randomCheckinEntry(s, "u1")
		if !e.AddedTried || e.RetryAt <= 0 {
			t.Errorf("entry=%+v want added_tried=true and RetryAt preserved", e)
		}
		if !waitForScheduler(t, time.Second, func() bool { return mock.resources() >= 1 }) {
			t.Errorf("failed immediate attempt should still refresh balance: resources=%d", mock.resources())
		}
	})
}

// TestRandomCheckinSkipsManuallyCheckedIn 用户已手动签到（Pool.CheckinDone=true）时
// 随机计划不发起任何 DailyCheckin，entry 直接记 success。
func TestRandomCheckinSkipsManuallyCheckedIn(t *testing.T) {
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	p.NoteCheckinDone("u1")
	mock := &randomCheckinMock{}
	srv := mock.server()
	defer srv.Close()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	now := randomCheckinTestTime(7, 0, 0)
	s := newRandomCheckinTestScheduler(t, p, up, filepath.Join(t.TempDir(), "checkin-random.json"), func() time.Time { return now })
	s.randomCheckin.tick(context.Background(), s)
	if got := mock.calls(); got != 0 {
		t.Errorf("manually checked-in account must not call upstream: calls=%d", got)
	}
	e, ok := randomCheckinEntry(s, "u1")
	if !ok || e.Status != checkinStatusSuccess {
		t.Fatalf("entry=%+v want success", e)
	}
	// 原计划窗口过后仍不发请求。
	s.randomCheckin.nowFn = func() time.Time { return randomCheckinTestTime(9, 45, 0) }
	s.randomCheckin.tick(context.Background(), s)
	if got := mock.calls(); got != 0 {
		t.Errorf("manually checked-in account must stay skipped: calls=%d", got)
	}
}

// TestRandomCheckinFailureRetry 失败重试与 30 秒硬冷却：
// - 09:45 首次失败后 RetryAt 重摇到 [09:45:30, 10:00)，1 秒后 tick 不补试；
// - 到 RetryAt 触发第 2 次并成功；
// - 09:59:40 失败窗口不足 30s → RetryAt=0 不再补试；
// - 两次失败后不再补试；tick 触发还有 now-LastAt>=30 硬冷却。
func TestRandomCheckinFailureRetry(t *testing.T) {
	newCase := func(t *testing.T, handler func(call int) (int, string)) (*Scheduler, *pool.Pool, *randomCheckinMock, func(time.Time)) {
		t.Helper()
		var mu sync.Mutex
		now := randomCheckinTestTime(7, 0, 0)
		nowFn := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		setNow := func(tm time.Time) {
			mu.Lock()
			now = tm
			mu.Unlock()
		}
		p := pool.New("")
		p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
		mock := &randomCheckinMock{handler: handler}
		srv := mock.server()
		t.Cleanup(srv.Close)
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		s := newRandomCheckinTestScheduler(t, p, up, filepath.Join(t.TempDir(), "checkin-random.json"), nowFn)
		s.randomCheckin.tick(context.Background(), s) // 07:00 生成当日 entry
		return s, p, mock, setNow
	}
	setEntryDue := func(s *Scheduler, planAt time.Time) {
		s.randomCheckin.mu.Lock()
		e := s.randomCheckin.accounts["u1"]
		e.PlanAt = planAt.Unix()
		e.RetryAt = 0
		s.randomCheckin.mu.Unlock()
	}

	t.Run("09:45失败后补试冷却与成功补试", func(t *testing.T) {
		s, p, mock, setNow := newCase(t, func(call int) (int, string) {
			if call == 1 {
				return http.StatusOK, `{"code":50001,"msg":"busy"}`
			}
			return http.StatusOK, `{"code":0,"msg":"ok","data":{}}`
		})
		s.randomCheckin.randInt64N = func(n int64) int64 { return 0 }
		setEntryDue(s, randomCheckinTestTime(9, 44, 59))
		setNow(randomCheckinTestTime(9, 45, 0))
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			e, ok := randomCheckinEntry(s, "u1")
			return ok && e.Status == checkinStatusFailed && e.Attempts == 1
		}) {
			e, _ := randomCheckinEntry(s, "u1")
			t.Fatalf("entry after first attempt=%+v want failed/attempts=1", e)
		}
		if got := mock.calls(); got != 1 {
			t.Fatalf("calls=%d want 1", got)
		}
		e, _ := randomCheckinEntry(s, "u1")
		minRetry := randomCheckinTestTime(9, 45, 30).Unix()
		maxRetry := randomCheckinTestTime(10, 0, 0).Unix()
		if e.RetryAt < minRetry || e.RetryAt >= maxRetry {
			t.Fatalf("retry_at=%d want [%d,%d)（失败后至少 30s 且落在补试窗口）", e.RetryAt, minRetry, maxRetry)
		}
		if !waitForScheduler(t, time.Second, func() bool { return mock.resources() >= 1 }) {
			t.Errorf("failed attempt should still refresh balance: resources=%d", mock.resources())
		}

		// 失败 1 秒后 tick：不得触发第二次请求。
		setNow(randomCheckinTestTime(9, 45, 1))
		s.randomCheckin.tick(context.Background(), s)
		time.Sleep(60 * time.Millisecond)
		if got := mock.calls(); got != 1 {
			t.Fatalf("retried 1s after failure: calls=%d want 1", got)
		}

		// 到 RetryAt 触发第 2 次并成功。
		setNow(time.Unix(e.RetryAt, 0))
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			e2, ok := randomCheckinEntry(s, "u1")
			return ok && e2.Status == checkinStatusSuccess && e2.Attempts == 2
		}) {
			e2, _ := randomCheckinEntry(s, "u1")
			t.Fatalf("entry after retry=%+v want success/attempts=2", e2)
		}
		if got := mock.calls(); got != 2 {
			t.Fatalf("calls=%d want 2", got)
		}
		if st, _ := p.Status("u1"); !st.CheckinDone {
			t.Error("CheckinDone should be true after retry success")
		}
		if !waitForScheduler(t, time.Second, func() bool { return mock.resources() >= 2 }) {
			t.Errorf("both attempts should refresh balance: resources=%d", mock.resources())
		}
		// 成功后再 tick 不再请求。
		setNow(randomCheckinTestTime(9, 55, 0))
		s.randomCheckin.tick(context.Background(), s)
		time.Sleep(60 * time.Millisecond)
		if got := mock.calls(); got != 2 {
			t.Errorf("extra request after success: calls=%d want 2", got)
		}
	})

	t.Run("09:59:40失败窗口不足30秒不再补试", func(t *testing.T) {
		s, _, mock, setNow := newCase(t, func(call int) (int, string) {
			return http.StatusOK, `{"code":50001,"msg":"busy"}`
		})
		setEntryDue(s, randomCheckinTestTime(9, 59, 39))
		setNow(randomCheckinTestTime(9, 59, 40))
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			e, ok := randomCheckinEntry(s, "u1")
			return ok && e.Status == checkinStatusFailed && e.Attempts == 1
		}) {
			t.Fatal("first attempt did not fail")
		}
		e, _ := randomCheckinEntry(s, "u1")
		if e.RetryAt != 0 {
			t.Fatalf("retry_at=%d want 0 (窗口不足 30s)", e.RetryAt)
		}
		if !waitForScheduler(t, time.Second, func() bool { return mock.resources() >= 1 }) {
			t.Errorf("failed attempt should still refresh balance: resources=%d", mock.resources())
		}
		setNow(randomCheckinTestTime(10, 1, 0))
		s.randomCheckin.tick(context.Background(), s)
		time.Sleep(80 * time.Millisecond)
		if got := mock.calls(); got != 1 {
			t.Errorf("retried after retry window: calls=%d want 1", got)
		}
	})

	t.Run("两次失败后不再补试", func(t *testing.T) {
		s, _, mock, setNow := newCase(t, func(call int) (int, string) {
			return http.StatusOK, `{"code":50001,"msg":"busy"}`
		})
		s.randomCheckin.randInt64N = func(n int64) int64 { return 0 }
		setEntryDue(s, randomCheckinTestTime(9, 44, 59))
		setNow(randomCheckinTestTime(9, 45, 0))
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			e, ok := randomCheckinEntry(s, "u1")
			return ok && e.Status == checkinStatusFailed && e.Attempts == 1
		}) {
			t.Fatal("first attempt did not fail")
		}
		e, _ := randomCheckinEntry(s, "u1")
		if e.RetryAt != randomCheckinTestTime(9, 45, 30).Unix() {
			t.Fatalf("retry_at=%d want 09:45:30", e.RetryAt)
		}
		setNow(time.Unix(e.RetryAt, 0))
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			e2, ok := randomCheckinEntry(s, "u1")
			return ok && e2.Status == checkinStatusFailed && e2.Attempts == 2
		}) {
			e2, _ := randomCheckinEntry(s, "u1")
			t.Fatalf("entry after retry=%+v want failed/attempts=2", e2)
		}
		e, _ = randomCheckinEntry(s, "u1")
		if e.RetryAt != 0 {
			t.Errorf("retry_at=%d want 0 after attempts=2", e.RetryAt)
		}
		if got := mock.calls(); got != 2 {
			t.Fatalf("calls=%d want 2", got)
		}
		setNow(randomCheckinTestTime(9, 59, 59))
		s.randomCheckin.tick(context.Background(), s)
		time.Sleep(80 * time.Millisecond)
		if got := mock.calls(); got != 2 {
			t.Errorf("retried after attempts=2: calls=%d want 2", got)
		}
	})

	t.Run("补试触发有30秒硬冷却", func(t *testing.T) {
		s, _, mock, setNow := newCase(t, func(call int) (int, string) {
			return http.StatusOK, `{"code":0,"msg":"ok","data":{}}`
		})
		// 手工构造 failed(Attempts=1) 且 RetryAt 早于冷却：tick 不得触发。
		s.randomCheckin.mu.Lock()
		e := s.randomCheckin.accounts["u1"]
		e.Status = checkinStatusFailed
		e.Attempts = 1
		e.LastAt = randomCheckinTestTime(9, 45, 0).Unix()
		e.RetryAt = randomCheckinTestTime(9, 45, 1).Unix()
		s.randomCheckin.mu.Unlock()
		setNow(randomCheckinTestTime(9, 45, 1))
		s.randomCheckin.tick(context.Background(), s)
		time.Sleep(60 * time.Millisecond)
		if got := mock.calls(); got != 0 {
			t.Fatalf("retry fired inside 30s cooldown: calls=%d want 0", got)
		}
		setNow(randomCheckinTestTime(9, 45, 30))
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == 1 }) {
			t.Fatalf("retry should fire after 30s cooldown: calls=%d want 1", mock.calls())
		}
	})
}

// TestRandomCheckinLateStartStaggersCatchup 迟到/窗口后启动不立即全池齐射：
// 每个过期号分到 now+5s、+35s、+65s 错峰时点，RetryAt 置 0；逐时点各触发一次。
func TestRandomCheckinLateStartStaggersCatchup(t *testing.T) {
	var mu sync.Mutex
	now := randomCheckinTestTime(10, 30, 0)
	setNow := func(tm time.Time) {
		mu.Lock()
		now = tm
		mu.Unlock()
	}
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	p := pool.New("")
	for _, uid := range []string{"u1", "u2", "u3"} {
		p.Add(&auth.Auth{UID: uid, AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	}
	mock := &randomCheckinMock{}
	srv := mock.server()
	defer srv.Close()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := newRandomCheckinTestScheduler(t, p, up, filepath.Join(t.TempDir(), "checkin-random.json"), nowFn)
	s.randomCheckin.tick(context.Background(), s)
	if got := mock.calls(); got != 0 {
		t.Fatalf("late-start tick must not fire immediately: calls=%d", got)
	}
	base := randomCheckinTestTime(10, 30, 0)
	slots := []time.Time{
		base.Add(checkinCatchupFirstDelay),
		base.Add(checkinCatchupFirstDelay + checkinCatchupSpacing),
		base.Add(checkinCatchupFirstDelay + 2*checkinCatchupSpacing),
	}
	uids := []string{"u1", "u2", "u3"}
	for i, uid := range uids {
		e, ok := randomCheckinEntry(s, uid)
		if !ok {
			t.Fatalf("%s entry missing", uid)
		}
		if e.PlanAt != slots[i].Unix() {
			t.Errorf("%s plan_at=%d want %d", uid, e.PlanAt, slots[i].Unix())
		}
		if e.RetryAt != 0 {
			t.Errorf("%s retry_at=%d want 0 (catch-up slot after 09:30)", uid, e.RetryAt)
		}
	}
	for i, slot := range slots {
		setNow(slot)
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == i+1 }) {
			t.Fatalf("slot %d: calls=%d want %d", i+1, mock.calls(), i+1)
		}
		if !waitForScheduler(t, time.Second, func() bool {
			e, ok := randomCheckinEntry(s, uids[i])
			return ok && e.Status == checkinStatusSuccess
		}) {
			t.Fatalf("slot %d account %s did not finish", i+1, uids[i])
		}
	}
}

// TestCheckinRandomStateCorruptionAndRecovery 状态文件损坏隔离、running 中断恢复、
// 跨日旧计划丢弃重建。
func TestCheckinRandomStateCorruptionAndRecovery(t *testing.T) {
	now := randomCheckinTestTime(7, 0, 0)
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	mock := &randomCheckinMock{}
	srv := mock.server()
	defer srv.Close()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}

	t.Run("损坏文件隔离并重建", func(t *testing.T) {
		stateFile := filepath.Join(t.TempDir(), "checkin-random.json")
		if err := os.WriteFile(stateFile, []byte("{not json"), 0o600); err != nil {
			t.Fatal(err)
		}
		s := newRandomCheckinTestScheduler(t, p, up, stateFile, func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s)
		if _, err := os.Stat(stateFile + ".corrupt"); err != nil {
			t.Fatalf("corrupt file should be quarantined: %v", err)
		}
		doc := readCheckinStateFile(t, stateFile)
		if doc.Date != "2026-12-30" || doc.Accounts["u1"] == nil {
			t.Fatalf("state should be rebuilt: %+v", doc)
		}
	})

	t.Run("running 恢复为 failed 且保留 attempts", func(t *testing.T) {
		stateFile := filepath.Join(t.TempDir(), "checkin-random.json")
		raw, _ := json.Marshal(checkinStateFile{
			Date: "2026-12-30",
			Accounts: map[string]*checkinEntry{
				"u1": {
					PlanAt:   randomCheckinTestTime(8, 30, 0).Unix(),
					RetryAt:  randomCheckinTestTime(9, 45, 0).Unix(),
					Attempts: 1,
					Status:   checkinStatusRunning,
					LastAt:   now.Unix(),
				},
			},
		})
		if err := os.WriteFile(stateFile, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		s := newRandomCheckinTestScheduler(t, p, up, stateFile, func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s)
		e, ok := randomCheckinEntry(s, "u1")
		if !ok || e.Status != checkinStatusFailed || e.Attempts != 1 || e.Message != checkinInterruptedMsg {
			t.Fatalf("entry=%+v want failed attempts=1 message=%q", e, checkinInterruptedMsg)
		}
		doc := readCheckinStateFile(t, stateFile)
		if doc.Accounts["u1"].Status != checkinStatusFailed {
			t.Errorf("persisted status=%q want failed", doc.Accounts["u1"].Status)
		}
	})

	t.Run("跨日旧计划丢弃重建", func(t *testing.T) {
		stateFile := filepath.Join(t.TempDir(), "checkin-random.json")
		raw, _ := json.Marshal(checkinStateFile{
			Date:       "2026-12-29",
			StreakDone: true,
			Accounts: map[string]*checkinEntry{
				"u1": {PlanAt: randomCheckinTestTime(8, 30, 0).Unix(), Status: checkinStatusSuccess, Attempts: 1},
			},
		})
		if err := os.WriteFile(stateFile, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		s := newRandomCheckinTestScheduler(t, p, up, stateFile, func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s)
		doc := readCheckinStateFile(t, stateFile)
		if doc.Date != "2026-12-30" || doc.StreakDone {
			t.Fatalf("date=%q streak_done=%v want today/false", doc.Date, doc.StreakDone)
		}
		e := doc.Accounts["u1"]
		if e == nil || e.Status != checkinStatusPending || e.Attempts != 0 {
			t.Fatalf("old day entry should be rebuilt: %+v", e)
		}
	})
}

// TestRandomCheckinCrossMidnightResponseDoesNotPolluteNewDay 23:59:59 发出、00:00:05
// 返回成功的请求不得把新一天 entry 标 success，也不得把 Pool.CheckinDone 误标今天；
// 新一天 entry 下一轮仍正常触发签到。
func TestRandomCheckinCrossMidnightResponseDoesNotPolluteNewDay(t *testing.T) {
	realToday := checkinDate(time.Now())
	dayT, err := time.ParseInLocation("2006-01-02", realToday, checkinCST)
	if err != nil {
		t.Fatal(err)
	}
	simToday := dayT
	simYesterday := dayT.AddDate(0, 0, -1)

	var mu sync.Mutex
	now := time.Date(simYesterday.Year(), simYesterday.Month(), simYesterday.Day(), 7, 0, 0, 0, checkinCST)
	getNow := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	setNow := func(tm time.Time) {
		mu.Lock()
		now = tm
		mu.Unlock()
	}

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	reqStarted := make(chan struct{})
	release := make(chan struct{})
	mock := &randomCheckinMock{}
	mock.handler = func(call int) (int, string) {
		if call == 1 {
			setNow(time.Date(simToday.Year(), simToday.Month(), simToday.Day(), 0, 0, 5, 0, checkinCST))
			close(reqStarted)
			<-release
		}
		return http.StatusOK, `{"code":0,"msg":"ok","data":{}}`
	}
	srv := mock.server()
	defer srv.Close()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	s := newRandomCheckinTestScheduler(t, p, up, filepath.Join(t.TempDir(), "checkin-random.json"), getNow)
	s.randomCheckin.tick(context.Background(), s) // 模拟昨天 07:00 生成计划
	s.randomCheckin.mu.Lock()
	e := s.randomCheckin.accounts["u1"]
	e.PlanAt = time.Date(simYesterday.Year(), simYesterday.Month(), simYesterday.Day(), 23, 59, 58, 0, checkinCST).Unix()
	s.randomCheckin.mu.Unlock()
	setNow(time.Date(simYesterday.Year(), simYesterday.Month(), simYesterday.Day(), 23, 59, 59, 0, checkinCST))
	s.randomCheckin.tick(context.Background(), s) // 发起请求（reqDay=昨天）
	select {
	case <-reqStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("checkin request did not start")
	}

	// 请求进行中跨过零点：tick 重置到新一天并生成今日 pending entry。
	s.randomCheckin.tick(context.Background(), s)
	newEntry, ok := randomCheckinEntry(s, "u1")
	if !ok || newEntry.Status == checkinStatusSuccess {
		t.Fatalf("new day entry=%+v want pending (not success)", newEntry)
	}

	close(release)
	if !waitForScheduler(t, 2*time.Second, func() bool { return mock.resources() >= 1 }) {
		t.Fatalf("post-attempt balance refresh did not run: resources=%d", mock.resources())
	}
	// 新一天 entry 不得被昨天请求标 success；pool 不得误标今天已签。
	if got, ok := randomCheckinEntry(s, "u1"); !ok || got.Status == checkinStatusSuccess {
		t.Fatalf("new day entry polluted by yesterday response: %+v", got)
	}
	if st, _ := p.Status("u1"); st.CheckinDone {
		t.Fatal("pool CheckinDone must not mark today for yesterday request")
	}

	// 推进到今天新 entry 的 PlanAt，下一轮应正常触发今天的签到。
	todayEntry, _ := randomCheckinEntry(s, "u1")
	setNow(time.Unix(todayEntry.PlanAt, 0))
	s.randomCheckin.tick(context.Background(), s)
	if !waitForScheduler(t, 2*time.Second, func() bool { return mock.calls() == 2 }) {
		t.Fatalf("today checkin not triggered: calls=%d want 2", mock.calls())
	}
	if !waitForScheduler(t, 2*time.Second, func() bool {
		st, _ := p.Status("u1")
		return st.CheckinDone
	}) {
		t.Fatal("today checkin success should mark CheckinDone")
	}
}

// TestRandomCheckinFailureStillRefreshesBalance 签到失败仍执行一次余额刷新并更新池余额。
func TestRandomCheckinFailureStillRefreshesBalance(t *testing.T) {
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	mock := &randomCheckinMock{}
	mock.handler = func(call int) (int, string) {
		return http.StatusOK, `{"code":50001,"msg":"busy"}`
	}
	srv := mock.server()
	defer srv.Close()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	now := randomCheckinTestTime(9, 45, 0)
	s := newRandomCheckinTestScheduler(t, p, up, "", func() time.Time { return now })
	s.randomCheckin.tick(context.Background(), s) // 09:45 首次 tick 生成 catchup 计划
	s.randomCheckin.mu.Lock()
	s.randomCheckin.accounts["u1"].PlanAt = now.Unix() - 1
	s.randomCheckin.mu.Unlock()
	s.randomCheckin.tick(context.Background(), s)
	if !waitForScheduler(t, 2*time.Second, func() bool {
		e, ok := randomCheckinEntry(s, "u1")
		return ok && e.Status == checkinStatusFailed && e.Attempts == 1
	}) {
		e, _ := randomCheckinEntry(s, "u1")
		t.Fatalf("entry=%+v want failed/attempts=1", e)
	}
	if !waitForScheduler(t, time.Second, func() bool { return mock.resources() >= 1 }) {
		t.Fatalf("failed attempt should refresh balance: resources=%d", mock.resources())
	}
	st, _ := p.Status("u1")
	if st.Credits != 500 {
		t.Errorf("pool credits=%d want 500 (balance refresh applied on failure)", st.Credits)
	}
	if st.CheckinDone {
		t.Error("failed attempt must not mark CheckinDone")
	}
}

// TestRandomCheckinStreakTiming 连登管家时机：
// 10:06 仍有未来 pending / 未补试 failed（在途）时不触发；全部落定且有号已签后
// 触发一次并置 streak_done=true，后续 tick 不再触发；手动 RunCheckinNow 也置 true。
func TestRandomCheckinStreakTiming(t *testing.T) {
	t.Run("10:06 pending 未落定不触发，落定后触发一次", func(t *testing.T) {
		stateFile := filepath.Join(t.TempDir(), "checkin-random.json")
		raw, _ := json.Marshal(checkinStateFile{
			Date: "2026-12-30",
			Accounts: map[string]*checkinEntry{
				"u1": {PlanAt: randomCheckinTestTime(8, 0, 0).Unix(), RetryAt: randomCheckinTestTime(9, 30, 0).Unix(), Attempts: 1, Status: checkinStatusSuccess, LastAt: randomCheckinTestTime(8, 0, 0).Unix()},
				"u2": {PlanAt: randomCheckinTestTime(10, 10, 0).Unix(), RetryAt: 0, Attempts: 0, Status: checkinStatusPending},
			},
		})
		if err := os.WriteFile(stateFile, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		p := pool.New("")
		p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
		p.Add(&auth.Auth{UID: "u2", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
		mock := &randomCheckinMock{}
		srv := mock.server()
		defer srv.Close()
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(10, 6, 0)
		s := newRandomCheckinTestScheduler(t, p, up, stateFile, func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s)
		if randomCheckinStreakDone(s) {
			t.Fatal("10:06 仍有 pending(PlanAt=10:10) 时不得触发连登管家")
		}
		if got := mock.streaks(); got != 0 {
			t.Fatalf("streak calls=%d want 0", got)
		}
		if got := mock.calls(); got != 0 {
			t.Fatalf("daily-checkin calls=%d want 0 (u1 success, u2 future)", got)
		}

		// 推到 10:10 触发 u2；落定后下一轮触发连登管家一次。
		now = randomCheckinTestTime(10, 10, 0)
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			e, ok := randomCheckinEntry(s, "u2")
			return ok && e.Status == checkinStatusSuccess
		}) {
			t.Fatal("u2 checkin did not finish")
		}
		now = randomCheckinTestTime(10, 10, 1)
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			return randomCheckinStreakDone(s) && mock.streaks() >= 1
		}) {
			t.Fatalf("streak should trigger after all settled: streakDone=%v streaks=%d", randomCheckinStreakDone(s), mock.streaks())
		}
		streakCount := mock.streaks()
		now = randomCheckinTestTime(10, 10, 2)
		s.randomCheckin.tick(context.Background(), s)
		time.Sleep(80 * time.Millisecond)
		if got := mock.streaks(); got != streakCount {
			t.Errorf("streak ran again after streak_done: calls=%d want %d", got, streakCount)
		}
		if doc := readCheckinStateFile(t, stateFile); !doc.StreakDone {
			t.Error("state file streak_done should be true")
		}
	})

	t.Run("10:06 failed 补试在途不触发，落定后触发一次", func(t *testing.T) {
		stateFile := filepath.Join(t.TempDir(), "checkin-random.json")
		raw, _ := json.Marshal(checkinStateFile{
			Date: "2026-12-30",
			Accounts: map[string]*checkinEntry{
				"u1": {PlanAt: randomCheckinTestTime(8, 0, 0).Unix(), RetryAt: randomCheckinTestTime(9, 30, 0).Unix(), Attempts: 1, Status: checkinStatusSuccess, LastAt: randomCheckinTestTime(8, 0, 0).Unix()},
				"u2": {PlanAt: randomCheckinTestTime(8, 0, 0).Unix(), RetryAt: randomCheckinTestTime(9, 58, 0).Unix(), Attempts: 1, Status: checkinStatusFailed, LastAt: randomCheckinTestTime(9, 57, 0).Unix()},
			},
		})
		if err := os.WriteFile(stateFile, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		p := pool.New("")
		p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
		p.Add(&auth.Auth{UID: "u2", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
		started := make(chan struct{})
		release := make(chan struct{})
		mock := &randomCheckinMock{}
		mock.handler = func(call int) (int, string) {
			if call == 1 {
				close(started)
				<-release
			}
			return http.StatusOK, `{"code":0,"msg":"ok","data":{}}`
		}
		srv := mock.server()
		defer srv.Close()
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(10, 6, 0)
		s := newRandomCheckinTestScheduler(t, p, up, stateFile, func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s) // 触发 u2 补试（请求阻塞在 mock）
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("u2 retry request did not start")
		}
		if randomCheckinStreakDone(s) {
			t.Fatal("补试在途时不得触发连登管家")
		}
		if got := mock.streaks(); got != 0 {
			t.Fatalf("streak calls=%d want 0 while retry in flight", got)
		}
		close(release)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			e, ok := randomCheckinEntry(s, "u2")
			return ok && e.Status == checkinStatusSuccess
		}) {
			t.Fatal("u2 retry did not finish")
		}
		now = randomCheckinTestTime(10, 6, 1)
		s.randomCheckin.tick(context.Background(), s)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			return randomCheckinStreakDone(s) && mock.streaks() >= 1
		}) {
			t.Fatalf("streak should trigger after retry settled: streakDone=%v streaks=%d", randomCheckinStreakDone(s), mock.streaks())
		}
		streakCount := mock.streaks()
		now = randomCheckinTestTime(10, 6, 2)
		s.randomCheckin.tick(context.Background(), s)
		time.Sleep(80 * time.Millisecond)
		if got := mock.streaks(); got != streakCount {
			t.Errorf("streak ran again: calls=%d want %d", got, streakCount)
		}
	})

	t.Run("手动 RunCheckinNow 后 streak_done 置 true", func(t *testing.T) {
		stateFile := filepath.Join(t.TempDir(), "checkin-random.json")
		p := pool.New("")
		p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
		mock := &randomCheckinMock{}
		srv := mock.server()
		defer srv.Close()
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(7, 0, 0)
		s := newRandomCheckinTestScheduler(t, p, up, stateFile, func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s)
		if randomCheckinStreakDone(s) {
			t.Fatal("07:00 尚未签到不应触发 streak")
		}
		s.RunCheckinNow()
		if !randomCheckinStreakDone(s) {
			t.Fatal("手动 RunCheckinNow 后 streak_done 应置 true")
		}
		doc := readCheckinStateFile(t, stateFile)
		if !doc.StreakDone {
			t.Error("state file streak_done should be true after RunCheckinNow")
		}
		e, _ := randomCheckinEntry(s, "u1")
		if e.Status != checkinStatusSuccess {
			t.Errorf("markCheckinSuccess did not update entry: %+v", e)
		}
	})
}

// TestRunCheckinNowRandomInflightMutualExclusion 手动 RunCheckinNow 与随机调度共享
// 按 uid 的 inflight：同 uid 不会并发发两个 daily-checkin（并发峰值恒为 1）。
func TestRunCheckinNowRandomInflightMutualExclusion(t *testing.T) {
	newConcurrencyMock := func(t *testing.T) (*httptest.Server, *atomic.Int32, *atomic.Int32, *atomic.Int32, chan struct{}, chan struct{}) {
		t.Helper()
		var calls, active, maxActive, resourceCalls atomic.Int32
		started := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/daily-checkin"):
				c := calls.Add(1)
				a := active.Add(1)
				for {
					m := maxActive.Load()
					if a <= m || maxActive.CompareAndSwap(m, a) {
						break
					}
				}
				if c == 1 {
					once.Do(func() { close(started) })
					<-release
				}
				active.Add(-1)
				_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{}}`))
			case strings.HasSuffix(r.URL.Path, "/get-user-resource"):
				resourceCalls.Add(1)
				_, _ = w.Write([]byte(`{"code":0,"data":{"Response":{"Data":{"Accounts":[{"CycleCapacitySize":1000,"CycleCapacityRemain":500,"CycleCapacityUsed":0}]}}}}`))
			default:
				_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{}}`))
			}
		}))
		t.Cleanup(srv.Close)
		return srv, &calls, &active, &maxActive, started, release
	}

	t.Run("手动在途时随机到点跳过", func(t *testing.T) {
		srv, calls, _, maxActive, started, release := newConcurrencyMock(t)
		p := pool.New("")
		p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(8, 15, 0)
		s := newRandomCheckinTestScheduler(t, p, up, "", func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s)
		s.randomCheckin.mu.Lock()
		s.randomCheckin.accounts["u1"].PlanAt = now.Unix() - 1
		s.randomCheckin.mu.Unlock()

		done := make(chan struct{})
		go func() {
			s.RunCheckinNow()
			close(done)
		}()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("manual checkin did not start")
		}
		// 手动占用 inflight 期间，随机到点 tick 不应再发请求。
		s.randomCheckin.tick(context.Background(), s)
		time.Sleep(80 * time.Millisecond)
		if got := calls.Load(); got != 1 {
			t.Fatalf("concurrent daily-checkin calls=%d want 1", got)
		}
		close(release)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("RunCheckinNow did not finish")
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("daily-checkin calls=%d want 1", got)
		}
		if got := maxActive.Load(); got != 1 {
			t.Errorf("max concurrent daily-checkin=%d want 1", got)
		}
	})

	t.Run("随机在途时手动签到跳过但照常刷余额", func(t *testing.T) {
		srv, calls, _, maxActive, started, release := newConcurrencyMock(t)
		p := pool.New("")
		p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
		up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
		now := randomCheckinTestTime(8, 15, 0)
		s := newRandomCheckinTestScheduler(t, p, up, "", func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s)
		s.randomCheckin.mu.Lock()
		s.randomCheckin.accounts["u1"].PlanAt = now.Unix() - 1
		s.randomCheckin.mu.Unlock()
		s.randomCheckin.tick(context.Background(), s) // 触发随机请求（mock 阻塞）
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("random checkin did not start")
		}
		s.RunCheckinNow() // 同 uid inflight 被占：跳过 DailyCheckin，仍刷余额
		if got := calls.Load(); got != 1 {
			t.Fatalf("daily-checkin calls=%d want 1 (manual must skip)", got)
		}
		if got := maxActive.Load(); got != 1 {
			t.Fatalf("max concurrent daily-checkin=%d want 1", got)
		}
		close(release)
		if !waitForScheduler(t, 2*time.Second, func() bool {
			e, ok := randomCheckinEntry(s, "u1")
			return ok && e.Status == checkinStatusSuccess
		}) {
			t.Fatal("random checkin did not finish")
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("daily-checkin calls=%d want 1", got)
		}
		if got := maxActive.Load(); got != 1 {
			t.Errorf("max concurrent daily-checkin=%d want 1", got)
		}
	})
}

// TestCheckinRandomReloadRescheduleDeterministic 重启重排按 (PlanAt, uid) 排序：
// 同一状态文件多次加载分配顺序一致；重排后 RetryAt<=PlanAt 的置 0。
func TestCheckinRandomReloadRescheduleDeterministic(t *testing.T) {
	now := randomCheckinTestTime(11, 0, 0)
	p := pool.New("")
	for _, uid := range []string{"u1", "u2", "u3"} {
		p.Add(&auth.Auth{UID: uid, AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	}
	mock := &randomCheckinMock{}
	srv := mock.server()
	defer srv.Close()
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}

	writeState := func() string {
		path := filepath.Join(t.TempDir(), "checkin-random.json")
		raw, _ := json.Marshal(checkinStateFile{
			Date: "2026-12-30",
			Accounts: map[string]*checkinEntry{
				"u1": {PlanAt: randomCheckinTestTime(8, 0, 0).Unix(), RetryAt: randomCheckinTestTime(8, 30, 0).Unix(), Status: checkinStatusPending},
				"u2": {PlanAt: randomCheckinTestTime(8, 0, 0).Unix(), RetryAt: randomCheckinTestTime(9, 0, 0).Unix(), Status: checkinStatusPending},
				"u3": {PlanAt: randomCheckinTestTime(8, 0, 0).Unix(), RetryAt: randomCheckinTestTime(9, 30, 0).Unix(), Status: checkinStatusPending},
			},
		})
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	load := func(path string) checkinStateFile {
		s := newRandomCheckinTestScheduler(t, p, up, path, func() time.Time { return now })
		s.randomCheckin.tick(context.Background(), s)
		return readCheckinStateFile(t, path)
	}
	doc1 := load(writeState())
	doc2 := load(writeState())
	wantPlan := map[string]int64{
		"u1": now.Add(checkinCatchupFirstDelay).Unix(),
		"u2": now.Add(checkinCatchupFirstDelay + checkinCatchupSpacing).Unix(),
		"u3": now.Add(checkinCatchupFirstDelay + 2*checkinCatchupSpacing).Unix(),
	}
	for _, doc := range []checkinStateFile{doc1, doc2} {
		for uid, want := range wantPlan {
			e := doc.Accounts[uid]
			if e == nil {
				t.Fatalf("%s missing", uid)
			}
			if e.PlanAt != want {
				t.Errorf("%s plan_at=%d want %d (按 PlanAt/uid 确定性分配)", uid, e.PlanAt, want)
			}
			if e.RetryAt != 0 {
				t.Errorf("%s retry_at=%d want 0 (RetryAt<=PlanAt 重排清零)", uid, e.RetryAt)
			}
		}
	}
}

// TestBlackcatSkipsDailyLimitReachedAccounts 夜猫子（RunBlackcatNow）按账号日消耗积分
// 上限门控：达当日上限的账号跳过整段夜间对话（不发 BlackcatNeed 查询也不发
// /v2/chat/completions）；未达上限的对照账号必须真实完成夜猫子流程（发 chat + 上报），
// 证明"跳过"是日上限门控生效而非夜猫子窗口未到或整体空转。
func TestBlackcatSkipsDailyLimitReachedAccounts(t *testing.T) {
	restoreClock := nowForNightWindow
	nowForNightWindow = func() time.Time { return time.Date(2026, 10, 7, 23, 30, 0, 0, time.Local) }
	t.Cleanup(func() { nowForNightWindow = restoreClock })

	oldDelay := activityAccountDelay
	activityAccountDelay = 0
	t.Cleanup(func() { activityAccountDelay = oldDelay })

	var mu sync.Mutex
	chatUIDs := map[string]int{}
	needUIDs := map[string]int{}
	reportUIDs := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uid := r.Header.Get("X-User-Id")
		switch {
		case strings.HasSuffix(r.URL.Path, "/activity/growth/tasks"):
			mu.Lock()
			needUIDs[uid]++
			mu.Unlock()
			// black_cat 还差 1 次对话（target=1 current=0）。
			w.Write([]byte(`{"code":0,"msg":"OK","data":{"tasks":[{"task_code":"black_cat","title":"夜猫子","target":1,"current":0,"accept_status":"accepted"}]}}`))
		case strings.HasSuffix(r.URL.Path, "/chat/completions"):
			mu.Lock()
			chatUIDs[uid]++
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"2\"}}]}\n\ndata: [DONE]\n\n"))
		case strings.HasSuffix(r.URL.Path, "/v2/report"):
			mu.Lock()
			reportUIDs[uid]++
			mu.Unlock()
			w.Write([]byte(`{"code":0,"msg":"OK","data":{}}`))
		default:
			w.Write([]byte(`{"code":0,"msg":"OK","data":{}}`))
		}
	}))
	defer srv.Close()

	p := pool.New("")
	p.Add(&auth.Auth{UID: "u-full", AccessToken: "at-full", RefreshToken: "rt-full", ExpiresAt: 9999999999, Domain: "www.codebuddy.cn"})
	p.Add(&auth.Auth{UID: "u-ok", AccessToken: "at-ok", RefreshToken: "rt-ok", ExpiresAt: 9999999999, Domain: "www.codebuddy.cn"})
	if !p.SetDailyCreditLimit("u-full", 10) {
		t.Fatal("SetDailyCreditLimit(u-full, 10) = false")
	}
	p.AddDailyCredit("u-full", 10)
	if st, _ := p.Status("u-full"); !st.DailyLimitReached {
		t.Fatalf("前置：u-full 应已达日上限: %+v", st)
	}

	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL, WebBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})
	s.RunBlackcatNow()

	mu.Lock()
	defer mu.Unlock()
	if got := chatUIDs["u-full"]; got != 0 {
		t.Errorf("达日上限账号 u-full 不应发起夜间对话，chat 请求=%d", got)
	}
	if got := needUIDs["u-full"]; got != 0 {
		t.Errorf("达日上限账号 u-full 不应进入 BlackcatNeed 查询，请求=%d", got)
	}
	if got := chatUIDs["u-ok"]; got != 1 {
		t.Errorf("未达上限对照账号 u-ok 应完成 1 次夜间对话，chat 请求=%d", got)
	}
	if got := reportUIDs["u-ok"]; got != 1 {
		t.Errorf("未达上限对照账号 u-ok 应上报 1 次对话事件，report 请求=%d", got)
	}
}
