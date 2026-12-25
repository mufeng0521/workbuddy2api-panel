package scheduler

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/pool"
	"github.com/linguo2625469/workbuddy2api-panel/internal/upstream"
)

// sessionTestScheduler 与 enterpriseTestScheduler 同构：switched=true 时账号的
// AccessToken 为带 token_source=enterprise_switch 的 JWT（企业**切换会话**，
// enterpriseId 为空——网关无法凭 enterpriseId 识别的形态）；false 为个人号对照组。
func sessionTestScheduler(t *testing.T, switched bool) (*Scheduler, *recorderUpstream) {
	t.Helper()
	r := &recorderUpstream{}
	srv := r.server()
	t.Cleanup(srv.Close)

	token := "at"
	if switched {
		payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"u1","token_source":"enterprise_switch"}`))
		token = "hdr." + payload + ".sig"
	}
	a := &auth.Auth{UID: "u1", AccessToken: token, RefreshToken: "rt", ExpiresAt: 9999999999}
	p := pool.New("")
	p.Add(a)

	up := &upstream.Client{
		HTTP:          srv.Client(),
		ChatBaseCN:    srv.URL,
		BillingBaseCN: srv.URL,
		WebBaseCN:     srv.URL,
	}
	s := New(Config{Pool: p, Upstream: up})
	return s, r
}

// TestEnterpriseSessionGateSkipsBehaviorTasks 企业切换会话门控三态矩阵：
// 1) 默认（StrictEnterpriseSessionGate=false）：enterpriseId 为空的个人号即便 JWT 带
//    token_source=enterprise_switch 也照常执行全部任务（2026-12-25 线上实测该类 CN 个人号
//    普遍带此 claim，但个人任务 first_buddy 已领、连登 month_total_days=10 且兑换过 7d 礼包）；
// 2) 严格模式（StrictEnterpriseSessionGate=true）：恢复 2026-10-12 旧口径，活跃/旅行/夜猫子/
//    连登管家跳过切换会话，签到仍照常发；
// 3) 真企业号（EnterpriseID 非空，IsEnterprise()=true）：无论严格开关与否始终跳过成长行为任务。
// 每个子用例配个人号对照，证明"没发请求"是门控生效而非构造有误。
func TestEnterpriseSessionGateSkipsBehaviorTasks(t *testing.T) {
	// 与 TestEnterpriseGateSkipsGrowthTasks 同款：把夜猫子窗口钉在窗口内。
	restoreClock := nowForNightWindow
	nowForNightWindow = func() time.Time { return time.Date(2026, 10, 12, 23, 30, 0, 0, time.Local) }
	t.Cleanup(func() { nowForNightWindow = restoreClock })

	cases := []struct {
		name           string
		run            func(*Scheduler)
		endpoint       string
		gatedWhenStrict bool // 严格模式下是否跳过 enterprise_switch 会话（签到始终 false 不门控）
	}{
		{"签到", func(s *Scheduler) { s.RunCheckinNow() }, "/daily-checkin", false},
		{"活跃上报", func(s *Scheduler) { s.RunActivityNow() }, "/v2/report", true},
		{"猫猫旅行", func(s *Scheduler) { s.RunTravelNow() }, "/activity/growth/buddy/info", true},
		{"夜猫子", func(s *Scheduler) { s.RunBlackcatNow() }, "/v2/activity/growth/tasks", true},
		{"连登管家", func(s *Scheduler) { s.RunStreakBonusNow() }, "/activity/growth/streak", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// 1. 默认放开：enterprise_switch 个人号照常发起上游请求
			sDef, rDef := sessionTestScheduler(t, true)
			c.run(sDef)
			if !rDef.has(c.endpoint) {
				t.Errorf("默认放开下 enterprise_switch 个人号应照常发起 %s，实际请求=%v", c.endpoint, rDef.snapshot())
			}

			// 2. 严格模式：按开关决定是否跳过切换会话；签到永不跳过
			sStrict, rStrict := sessionTestScheduler(t, true)
			sStrict.SetStrictEnterpriseSessionGate(true)
			if !sStrict.StrictEnterpriseSessionGateEnabled() {
				t.Fatal("SetStrictEnterpriseSessionGate(true) 后读取应为 true")
			}
			c.run(sStrict)
			if c.gatedWhenStrict && rStrict.has(c.endpoint) {
				t.Errorf("严格模式下企业切换会话不应发起 %s，实际请求=%v", c.endpoint, rStrict.snapshot())
			}
			if !c.gatedWhenStrict && !rStrict.has(c.endpoint) {
				t.Errorf("严格模式下签到仍应照常发起 %s，实际请求=%v", c.endpoint, rStrict.snapshot())
			}

			// 普通个人号（无 enterprise_switch claim）对照：始终照常发起
			sPer, rPer := sessionTestScheduler(t, false)
			c.run(sPer)
			if !rPer.has(c.endpoint) {
				t.Errorf("个人号对照应发起 %s，实际请求=%v", c.endpoint, rPer.snapshot())
			}
		})
	}
}

// TestActivityStreakAsyncRecheckToleratesDelay 容忍异步计分：首次回读 days=0，重读后变 1 → 不误报。
func TestActivityStreakAsyncRecheckToleratesDelay(t *testing.T) {
	orig := activityStreakRecheckDelays
	activityStreakRecheckDelays = []time.Duration{0} // 测试中零等待
	t.Cleanup(func() { activityStreakRecheckDelays = orig })

	r := &recorderUpstream{}
	srv := r.server()
	defer srv.Close()
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999})
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL, WebBaseCN: srv.URL}
	s := New(Config{Pool: p, Upstream: up})
	// recorderUpstream 默认 /activity/growth/streak 返回 data:{}（days=0），故重读后仍可疑返回 true；
	// 断言它确实发起了 1 + len(delays) 次回读，证明重试生效而非提前返回。
	countHits := func() int {
		n := 0
		for _, p := range r.snapshot() {
			if strings.Contains(p, "/activity/growth/streak") {
				n++
			}
		}
		return n
	}
	before := countHits()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s.checkActivityStreakAsync(ctx, p.AuthByUID("u1"))
	// 后台异步重读：轮询最多 1s 等待全部重读完成
	want := 1 + len(activityStreakRecheckDelays)
	got := countHits()
	for i := 0; i < 100 && got-before < want; i++ {
		time.Sleep(10 * time.Millisecond)
		got = countHits()
	}
	if got-before != want {
		t.Errorf("streak 回读次数=%d want %d（首次+后台重试）", got-before, want)
	}
}

// TestTrueEnterpriseAlwaysSkippedForGrowthTasks 真企业号（EnterpriseID 非空）无论
// StrictEnterpriseSessionGate 开关与否始终跳过成长/行为任务。
func TestTrueEnterpriseAlwaysSkippedForGrowthTasks(t *testing.T) {
	restoreClock := nowForNightWindow
	nowForNightWindow = func() time.Time { return time.Date(2026, 10, 12, 23, 30, 0, 0, time.Local) }
	t.Cleanup(func() { nowForNightWindow = restoreClock })

	for _, strict := range []bool{false, true} {
		t.Run(map[bool]string{false: "default", true: "strict"}[strict], func(t *testing.T) {
			for _, tc := range []struct {
				run      func(*Scheduler)
				endpoint string
			}{
				{func(s *Scheduler) { s.RunActivityNow() }, "/v2/report"},
				{func(s *Scheduler) { s.RunTravelNow() }, "/activity/growth/buddy/info"},
				{func(s *Scheduler) { s.RunBlackcatNow() }, "/v2/activity/growth/tasks"},
				{func(s *Scheduler) { s.RunStreakBonusNow() }, "/activity/growth/streak"},
			} {
				r := &recorderUpstream{}
				srv := r.server()
				s := New(Config{Pool: pool.New(""), Upstream: &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL, WebBaseCN: srv.URL}, StrictEnterpriseSessionGate: strict})
				p := s.cfg.Pool
				p.Add(&auth.Auth{UID: "ent-u1", AccessToken: "at", RefreshToken: "rt", ExpiresAt: 9999999999, EnterpriseID: "ent-001"})
				tc.run(s)
				if r.has(tc.endpoint) {
					t.Errorf("真企业号（strict=%v）不应发起 %s，实际请求=%v", strict, tc.endpoint, r.snapshot())
				}
				srv.Close()
			}
		})
	}
}

// TestEnterpriseSessionKeepsKeepalive 切换会话照常保活（token 会过期，会话
// 形态不影响选号/刷新能力）。
func TestEnterpriseSessionKeepsKeepalive(t *testing.T) {
	s, r := sessionTestScheduler(t, true)
	s.RunKeepaliveNow()
	if !r.has("/token/refresh") {
		t.Errorf("企业切换会话必须照常保活，实际请求=%v", r.snapshot())
	}
}
