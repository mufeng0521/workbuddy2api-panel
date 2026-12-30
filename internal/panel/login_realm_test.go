package panel

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/pool"
	"github.com/linguo2625469/workbuddy2api-panel/internal/scheduler"
	"github.com/linguo2625469/workbuddy2api-panel/internal/upstream"
)

// TestLoginEndpoints realm→端点映射：global 三端点全在 workbuddy.ai 域，
// cn/空/非法值 → copilot.tencent.com（零回归兜底）。
func TestLoginEndpoints(t *testing.T) {
	cases := []struct {
		realm      string
		wantState  string
		wantOrigin string
	}{
		{"global", "https://www.workbuddy.ai/v2/plugin/auth/state?platform=CLI", "https://www.workbuddy.ai"},
		{"cn", "https://copilot.tencent.com/v2/plugin/auth/state?platform=CLI", "https://www.codebuddy.cn"},
		{"", "https://copilot.tencent.com/v2/plugin/auth/state?platform=CLI", "https://www.codebuddy.cn"},
		{"weird", "https://copilot.tencent.com/v2/plugin/auth/state?platform=CLI", "https://www.codebuddy.cn"},
	}
	for _, c := range cases {
		t.Run(c.realm, func(t *testing.T) {
			st, tok, acct, origin := loginEndpoints(c.realm)
			if st != c.wantState {
				t.Errorf("realm=%q state=%q want %q", c.realm, st, c.wantState)
			}
			if origin != c.wantOrigin {
				t.Errorf("realm=%q origin=%q want %q", c.realm, origin, c.wantOrigin)
			}
			// token/account 端点必与 state 同 base。
			if c.realm == "global" {
				if tok[:len("https://www.workbuddy.ai")] != "https://www.workbuddy.ai" ||
					acct[:len("https://www.workbuddy.ai")] != "https://www.workbuddy.ai" {
					t.Errorf("global token/account endpoints should be workbuddy.ai: %q %q", tok, acct)
				}
			} else {
				if tok[:len("https://copilot.tencent.com")] != "https://copilot.tencent.com" ||
					acct[:len("https://copilot.tencent.com")] != "https://copilot.tencent.com" {
					t.Errorf("cn token/account endpoints should be copilot.tencent.com: %q %q", tok, acct)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// loginPoll / importCockpit 异步化测试辅助
// ---------------------------------------------------------------------------

// loginTestTransport 把 login.go 固定上游域请求改写到本地 httptest server，
// 以便测试完整走 loginPoll（auth/token、login/account）而不触外网。
type loginTestTransport struct {
	base *url.URL
	rt   http.RoundTripper
}

func (t loginTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r2 := req.Clone(req.Context())
	r2.URL.Scheme = t.base.Scheme
	r2.URL.Host = t.base.Host
	return t.rt.RoundTrip(r2)
}

// panelTestUpstream 同时模拟登录 OAuth 端点与 upstream.Client 计费/激活端点。
type panelTestUpstream struct {
	srv *httptest.Server

	mu            sync.Mutex
	dailyByUID    map[string]int
	registerCalls int
	trialCalls    int

	loginTokenCalls   int
	loginAccountCalls int
	userResourceCalls int

	loginTokenDelay time.Duration

	loginUID          string
	loginNick         string
	loginEnterpriseID string
	loginDomain       string

	blockDaily  bool
	release     chan struct{}
	releaseOnce sync.Once
}

func newPanelTestUpstream(t *testing.T) *panelTestUpstream {
	t.Helper()
	u := &panelTestUpstream{
		dailyByUID: map[string]int{},
		release:    make(chan struct{}),
	}
	u.srv = httptest.NewServer(http.HandlerFunc(u.handle))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *panelTestUpstream) unblockDaily() {
	u.releaseOnce.Do(func() { close(u.release) })
}

func (u *panelTestUpstream) handle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	uid := strings.TrimPrefix(token, "at-")
	switch {
	case strings.HasPrefix(r.URL.Path, "/v2/plugin/auth/token"):
		u.mu.Lock()
		u.loginTokenCalls++
		tokenCall := u.loginTokenCalls
		tokenDelay := u.loginTokenDelay
		u.mu.Unlock()
		if tokenCall == 1 && tokenDelay > 0 {
			time.Sleep(tokenDelay)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0, "msg": "ok",
			"data": map[string]any{
				"accessToken":  "at-" + u.loginUID,
				"refreshToken": "rt-" + u.loginUID,
				"expiresIn":    3600,
				"domain":       u.loginDomain,
			},
		})
	case strings.HasPrefix(r.URL.Path, "/v2/plugin/login/account"):
		u.mu.Lock()
		u.loginAccountCalls++
		u.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 0, "msg": "ok",
			"data": map[string]any{
				"uid":          u.loginUID,
				"enterpriseId": u.loginEnterpriseID,
				"nickname":     u.loginNick,
			},
		})
	case strings.HasSuffix(r.URL.Path, "/daily-checkin"):
		u.mu.Lock()
		u.dailyByUID[uid]++
		u.mu.Unlock()
		if u.blockDaily {
			select {
			case <-u.release:
			case <-time.After(1500 * time.Millisecond):
			}
		}
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{}}`))
	case strings.HasSuffix(r.URL.Path, "/get-user-resource"):
		u.mu.Lock()
		u.userResourceCalls++
		u.mu.Unlock()
		_, _ = w.Write([]byte(`{"code":0,"data":{"Response":{"Data":{"Accounts":[{"CycleCapacitySize":1000,"CycleCapacityRemain":700}]}}}}`))
	case strings.HasSuffix(r.URL.Path, "/get-enterprise-user-usage"):
		_, _ = w.Write([]byte(`{"code":0,"data":{"credit":0,"limitNum":1000}}`))
	case strings.HasPrefix(r.URL.Path, "/auth/realms/copilot/overseas/user/register"):
		u.mu.Lock()
		u.registerCalls++
		u.mu.Unlock()
		_, _ = w.Write([]byte(`{"code":200,"msg":"register success"}`))
	case r.URL.Path == "/billing/ide/trial":
		u.mu.Lock()
		u.trialCalls++
		u.mu.Unlock()
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":{}}`))
	default:
		http.NotFound(w, r)
	}
}

func (u *panelTestUpstream) dailyCount(uid string) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.dailyByUID[uid]
}

func (u *panelTestUpstream) registerCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.registerCalls
}

func (u *panelTestUpstream) trialCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.trialCalls
}

func (u *panelTestUpstream) loginTokenCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.loginTokenCalls
}

func (u *panelTestUpstream) loginAccountCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.loginAccountCalls
}

func (u *panelTestUpstream) userResourceCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.userResourceCalls
}

func newPanelTestUpstreamClient(u *panelTestUpstream) *upstream.Client {
	return &upstream.Client{
		HTTP:              u.srv.Client(),
		ChatBaseCN:        u.srv.URL,
		BillingBaseCN:     u.srv.URL,
		ChatBaseGlobal:    u.srv.URL,
		BillingBaseGlobal: u.srv.URL,
		GlobalEnabled:     true,
	}
}

func newLoginTestEnv(t *testing.T, u *panelTestUpstream, withScheduler bool) (*Panel, *pool.Pool) {
	t.Helper()
	pl := pool.New("")
	t.Cleanup(pl.Close)
	up := newPanelTestUpstreamClient(u)
	var sch *scheduler.Scheduler
	if withScheduler {
		sch = scheduler.New(scheduler.Config{Pool: pl, Upstream: up})
	}
	p := New(Config{
		Version:   "test",
		Pool:      pl,
		Upstream:  up,
		Scheduler: sch,
		AuthDir:   t.TempDir(),
	})
	return p, pl
}

func withMockLoginHTTP(t *testing.T, u *panelTestUpstream) {
	t.Helper()
	base, err := url.Parse(u.srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	rt := u.srv.Client().Transport
	if rt == nil {
		rt = http.DefaultTransport
	}
	old := loginHTTP
	loginHTTP = &http.Client{Transport: loginTestTransport{base: base, rt: rt}}
	t.Cleanup(func() { loginHTTP = old })
}

func addLoginSession(p *Panel, state, realm string) {
	p.loginMu.Lock()
	p.logins[state] = loginSession{created: time.Now(), realm: realm}
	p.loginMu.Unlock()
}

func doLoginPoll(t *testing.T, p *Panel, state string) (*httptest.ResponseRecorder, time.Duration) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/panel/api/login/poll?state="+url.QueryEscape(state), nil)
	rec := httptest.NewRecorder()
	start := time.Now()
	p.ServeHTTP(rec, req)
	return rec, time.Since(start)
}

func waitPoolCondition(t *testing.T, pl *pool.Pool, uid string, timeout time.Duration, cond func(pool.Status) bool, desc string) pool.Status {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var st pool.Status
	var ok bool
	for {
		st, ok = pl.Status(uid)
		if ok && cond(st) {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待 %s uid=%s 超时：ok=%v status=%+v", desc, uid, ok, st)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func postCockpitImport(t *testing.T, p *Panel, accounts []map[string]any) (int, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("file", "accounts.json")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(accounts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/panel/api/import/cockpit", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

type loginPollResp struct {
	Done           bool   `json:"done"`
	UID            string `json:"uid"`
	Nickname       string `json:"nickname"`
	Realm          string `json:"realm"`
	Credits        int64  `json:"credits"`
	CreditsTotal   int64  `json:"credits_total"`
	CheckinMessage string `json:"checkin_message"`
}

// TestLoginPollGlobalPersonalAsyncCheckinFallback global 个人号登录：
// loginPoll 必须立即返回（不等待被阻塞的 daily-checkin），后台兜底路径完成
// DailyCheckin + NoteCheckinDone + 余额刷新，同时保留 global 激活与 trial 领取。
func TestLoginPollGlobalPersonalAsyncCheckinFallback(t *testing.T) {
	u := newPanelTestUpstream(t)
	u.loginUID = "gl-person-1"
	u.loginNick = "国际个人"
	u.loginDomain = "workbuddy.ai"
	u.blockDaily = true
	withMockLoginHTTP(t, u)
	p, pl := newLoginTestEnv(t, u, false)

	const state = "st-global-personal"
	addLoginSession(p, state, "global")

	rec, elapsed := doLoginPoll(t, p, state)
	if rec.Code != http.StatusOK {
		t.Fatalf("loginPoll status=%d body=%s", rec.Code, rec.Body.String())
	}
	if elapsed > 800*time.Millisecond {
		t.Fatalf("loginPoll 耗时 %v，应在后台签到完成前立即返回", elapsed)
	}
	var resp loginPollResp
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode loginPoll: %v body=%s", err, rec.Body.String())
	}
	if !resp.Done || resp.UID != "gl-person-1" || resp.Nickname != "国际个人" || resp.Realm != "global" {
		t.Fatalf("loginPoll resp=%+v", resp)
	}
	if resp.Credits != -1 || resp.CreditsTotal != 0 {
		t.Fatalf("异步返回 credits=%d/%d want -1/0", resp.Credits, resp.CreditsTotal)
	}
	if resp.CheckinMessage != "后台签到与积分刷新中" {
		t.Fatalf("checkin_message=%q want 后台签到与积分刷新中", resp.CheckinMessage)
	}
	// 完成态缓存：会话保留并标记 done，不再删除。
	p.loginMu.Lock()
	sess, still := p.logins[state]
	p.loginMu.Unlock()
	if !still || !sess.done || sess.result == nil {
		t.Fatalf("登录会话应保留完成缓存: known=%v sess=%+v", still, sess)
	}

	// 首次返回后立即二次轮询同一 state：幂等返回 200 done:true，且不再请求上游登录接口。
	rec2, _ := doLoginPoll(t, p, state)
	if rec2.Code != http.StatusOK {
		t.Fatalf("二次 loginPoll status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var resp2 loginPollResp
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode 二次 loginPoll: %v body=%s", err, rec2.Body.String())
	}
	if !resp2.Done || resp2.UID != resp.UID || resp2 != resp {
		t.Fatalf("二次 loginPoll resp=%+v want %+v", resp2, resp)
	}
	if u.loginTokenCount() != 1 || u.loginAccountCount() != 1 {
		t.Fatalf("二次轮询不应再请求上游登录接口: token=%d account=%d want 1/1", u.loginTokenCount(), u.loginAccountCount())
	}

	u.unblockDaily()
	waitPoolCondition(t, pl, "gl-person-1", 3*time.Second, func(st pool.Status) bool {
		return st.CheckinDone && st.Credits == 700
	}, "global 个人号后台签到+刷余额")

	// 后台签到完成后再 poll 一次：仍返回缓存结果，且不重复触发签到/激活/trial。
	rec3, _ := doLoginPoll(t, p, state)
	if rec3.Code != http.StatusOK {
		t.Fatalf("三次 loginPoll status=%d body=%s", rec3.Code, rec3.Body.String())
	}
	var resp3 loginPollResp
	if err := json.Unmarshal(rec3.Body.Bytes(), &resp3); err != nil {
		t.Fatalf("decode 三次 loginPoll: %v body=%s", err, rec3.Body.String())
	}
	if !resp3.Done || resp3.UID != resp.UID || resp3 != resp {
		t.Fatalf("三次 loginPoll resp=%+v want %+v", resp3, resp)
	}
	if got := u.dailyCount("gl-person-1"); got != 1 {
		t.Fatalf("daily-checkin 次数=%d want 1", got)
	}
	if u.registerCount() != 1 || u.trialCount() != 1 {
		t.Fatalf("global 激活/trial 次数 register=%d trial=%d want 1/1", u.registerCount(), u.trialCount())
	}
	if u.loginTokenCount() != 1 || u.loginAccountCount() != 1 {
		t.Fatalf("重复轮询不应再请求上游登录接口: token=%d account=%d want 1/1", u.loginTokenCount(), u.loginAccountCount())
	}
}

// TestLoginPollGlobalPersonalSchedulerIntegration 调度器路径：loginPoll 把 global
// 个人号交给 NoteAddedPersonalAccount，调度器异步完成签到、CheckinDone 与余额刷新。
func TestLoginPollGlobalPersonalSchedulerIntegration(t *testing.T) {
	u := newPanelTestUpstream(t)
	u.loginUID = "gl-sched-1"
	u.loginNick = "国际调度号"
	u.loginDomain = "workbuddy.ai"
	withMockLoginHTTP(t, u)
	p, pl := newLoginTestEnv(t, u, true)

	const state = "st-global-sched"
	addLoginSession(p, state, "global")

	rec, _ := doLoginPoll(t, p, state)
	if rec.Code != http.StatusOK {
		t.Fatalf("loginPoll status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp loginPollResp
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode loginPoll: %v body=%s", err, rec.Body.String())
	}
	if !resp.Done || resp.UID != "gl-sched-1" || resp.Realm != "global" || resp.Credits != -1 {
		t.Fatalf("loginPoll resp=%+v", resp)
	}

	waitPoolCondition(t, pl, "gl-sched-1", 3*time.Second, func(st pool.Status) bool {
		return st.CheckinDone && st.Credits == 700
	}, "调度器 NoteAddedPersonalAccount 后台签到")
	if got := u.dailyCount("gl-sched-1"); got != 1 {
		t.Fatalf("daily-checkin 次数=%d want 1", got)
	}
	if u.registerCount() != 1 || u.trialCount() != 1 {
		t.Fatalf("global 激活/trial 次数 register=%d trial=%d want 1/1", u.registerCount(), u.trialCount())
	}
}

// TestImportCockpitEnterpriseGateAndBackgroundCheckin 导入：企业号 enterprise_id
// 必须写入 Auth 且绝不调用 daily-checkin（只刷额度）；CN/global 个人号在后台完成
// DailyCheckin 与 CheckinDone，global 个人号保留激活+trial。
func TestImportCockpitEnterpriseGateAndBackgroundCheckin(t *testing.T) {
	u := newPanelTestUpstream(t)
	p, pl := newLoginTestEnv(t, u, false)
	p.importGapFn = func() time.Duration { return 0 }

	accounts := []map[string]any{
		{
			"uid":           "ent-1",
			"nickname":      "企业号",
			"enterprise_id": "ent-001",
			"access_token":  "at-ent-1",
			"refresh_token": "rt-ent-1",
			"expires_at":    time.Now().Add(24 * time.Hour).UnixMilli(),
			"domain":        "copilot.tencent.com",
		},
		{
			"uid":           "cn-1",
			"nickname":      "国内个人",
			"access_token":  "at-cn-1",
			"refresh_token": "rt-cn-1",
			"expires_at":    time.Now().Add(24 * time.Hour).UnixMilli(),
		},
		{
			"uid":           "gl-1",
			"nickname":      "国际个人",
			"access_token":  "at-gl-1",
			"refresh_token": "rt-gl-1",
			"expires_at":    time.Now().Add(24 * time.Hour).UnixMilli(),
			"domain":        "workbuddy.ai",
		},
	}

	code, body := postCockpitImport(t, p, accounts)
	if code != http.StatusOK {
		t.Fatalf("import status=%d body=%s", code, body)
	}
	var resp struct {
		OK       bool     `json:"ok"`
		Total    int      `json:"total"`
		Imported int      `json:"imported"`
		Skipped  int      `json:"skipped"`
		Errors   []string `json:"errors"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("decode import: %v body=%s", err, body)
	}
	if !resp.OK || resp.Total != 3 || resp.Imported != 3 || resp.Skipped != 0 {
		t.Fatalf("import resp=%+v body=%s", resp, body)
	}

	ent := pl.AuthByUID("ent-1")
	if ent == nil || ent.EnterpriseID != "ent-001" || !ent.IsEnterprise() {
		t.Fatalf("企业号 EnterpriseID 未写入: %+v", ent)
	}

	waitPoolCondition(t, pl, "ent-1", 3*time.Second, func(st pool.Status) bool {
		return st.Credits == 1000
	}, "企业号后台额度刷新")
	waitPoolCondition(t, pl, "cn-1", 3*time.Second, func(st pool.Status) bool {
		return st.CheckinDone && st.Credits == 700
	}, "CN 个人号后台签到+刷余额")
	waitPoolCondition(t, pl, "gl-1", 3*time.Second, func(st pool.Status) bool {
		return st.CheckinDone && st.Credits == 700
	}, "global 个人号后台签到+刷余额")

	if got := u.dailyCount("ent-1"); got != 0 {
		t.Fatalf("企业号不应收到 daily-checkin，实际 %d 次", got)
	}
	if got := u.dailyCount("cn-1"); got != 1 {
		t.Fatalf("CN 个人号 daily-checkin=%d want 1", got)
	}
	if got := u.dailyCount("gl-1"); got != 1 {
		t.Fatalf("global 个人号 daily-checkin=%d want 1", got)
	}
	if u.registerCount() != 1 || u.trialCount() != 1 {
		t.Fatalf("global 激活/trial 次数 register=%d trial=%d want 1/1", u.registerCount(), u.trialCount())
	}
}

// TestImportCockpitEnterpriseCamelCase 导入 enterpriseId 驼峰字段、双字段优先级
// 与空蛇形回退：所有企业号都应写入 EnterpriseID 且后台只刷额度、不签到。
func TestImportCockpitEnterpriseCamelCase(t *testing.T) {
	u := newPanelTestUpstream(t)
	p, pl := newLoginTestEnv(t, u, false)
	p.importGapFn = func() time.Duration { return 0 }

	exp := time.Now().Add(24 * time.Hour).UnixMilli()
	accounts := []map[string]any{
		{
			"uid": "ent-camel", "nickname": "驼峰企业号",
			"enterpriseId":  "ent-camel-1",
			"access_token":  "at-ent-camel",
			"refresh_token": "rt-ent-camel",
			"expires_at":    exp,
		},
		{
			"uid": "ent-both", "nickname": "双字段企业号",
			"enterprise_id": "ent-snake", "enterpriseId": "ent-camel-should-lose",
			"access_token":  "at-ent-both",
			"refresh_token": "rt-ent-both",
			"expires_at":    exp,
		},
		{
			"uid": "ent-fallback", "nickname": "空蛇形回退",
			"enterprise_id": "", "enterpriseId": "ent-fallback-camel",
			"access_token":  "at-ent-fallback",
			"refresh_token": "rt-ent-fallback",
			"expires_at":    exp,
		},
	}
	code, body := postCockpitImport(t, p, accounts)
	if code != http.StatusOK {
		t.Fatalf("import status=%d body=%s", code, body)
	}
	var resp struct {
		OK       bool `json:"ok"`
		Imported int  `json:"imported"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("decode import: %v body=%s", err, body)
	}
	if !resp.OK || resp.Imported != 3 {
		t.Fatalf("import resp=%+v body=%s", resp, body)
	}

	want := map[string]string{
		"ent-camel":    "ent-camel-1",
		"ent-both":     "ent-snake",
		"ent-fallback": "ent-fallback-camel",
	}
	for uid, wantEnt := range want {
		a := pl.AuthByUID(uid)
		if a == nil || a.EnterpriseID != wantEnt || !a.IsEnterprise() {
			t.Fatalf("uid=%s EnterpriseID=%v IsEnterprise=%v want %q", uid, a, a != nil && a.IsEnterprise(), wantEnt)
		}
		waitPoolCondition(t, pl, uid, 3*time.Second, func(st pool.Status) bool {
			return st.Enterprise && st.Credits == 1000
		}, "企业号后台额度刷新")
	}
	for uid := range want {
		if got := u.dailyCount(uid); got != 0 {
			t.Fatalf("企业号 uid=%s 不应收到 daily-checkin，实际 %d 次", uid, got)
		}
	}
	if u.registerCount() != 0 || u.trialCount() != 0 {
		t.Fatalf("企业号不应触发 global 激活/trial: register=%d trial=%d", u.registerCount(), u.trialCount())
	}
}

// TestCheckinAllReentrantGuard 手动「全部签到」防连点：第一次执行阻塞期间再次触发
// 返回 started:false 且不会让上游签到请求翻倍；第一次完成后可再次触发。
func TestCheckinAllReentrantGuard(t *testing.T) {
	u := newPanelTestUpstream(t)
	u.blockDaily = true
	pl := pool.New("")
	t.Cleanup(pl.Close)
	up := newPanelTestUpstreamClient(u)
	sch := scheduler.New(scheduler.Config{Pool: pl, Upstream: up})
	p := New(Config{Version: "test", Pool: pl, Upstream: up, Scheduler: sch, AuthDir: t.TempDir()})
	pl.Add(&auth.Auth{
		UID: "cn-checkin-1", Nickname: "签到号",
		AccessToken:  "at-cn-checkin-1",
		RefreshToken: "rt-cn-checkin-1",
	})

	postCheckinAll := func() (int, map[string]any) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/panel/api/checkin_all", nil)
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}

	code, out := postCheckinAll()
	if code != http.StatusOK || out["started"] != true {
		t.Fatalf("首次 checkin_all code=%d out=%v", code, out)
	}
	deadline := time.Now().Add(2 * time.Second)
	for u.dailyCount("cn-checkin-1") < 1 {
		if time.Now().After(deadline) {
			t.Fatal("等待首次全量签到请求上游超时")
		}
		time.Sleep(20 * time.Millisecond)
	}

	code2, out2 := postCheckinAll()
	if code2 != http.StatusOK {
		t.Fatalf("二次 checkin_all code=%d", code2)
	}
	if out2["started"] != false {
		t.Fatalf("二次 checkin_all started=%v want false out=%v", out2["started"], out2)
	}
	if msg, _ := out2["message"].(string); !strings.Contains(msg, "正在执行中") {
		t.Fatalf("二次 checkin_all message=%q", msg)
	}
	// 若防连点失效，第二个 RunCheckinNow 会立刻再次打到 daily-checkin。
	time.Sleep(150 * time.Millisecond)
	if got := u.dailyCount("cn-checkin-1"); got != 1 {
		t.Fatalf("阻塞期间上游 daily-checkin 次数=%d want 1（防连点失效）", got)
	}

	u.unblockDaily()
	deadline = time.Now().Add(3 * time.Second)
	for p.checkinAllRunning.Load() {
		if time.Now().After(deadline) {
			t.Fatal("等待首次全量签到完成超时")
		}
		time.Sleep(20 * time.Millisecond)
	}
	code3, out3 := postCheckinAll()
	if code3 != http.StatusOK || out3["started"] != true {
		t.Fatalf("完成后第三次 checkin_all code=%d out=%v", code3, out3)
	}
	deadline = time.Now().Add(3 * time.Second)
	for p.checkinAllRunning.Load() {
		if time.Now().After(deadline) {
			t.Fatal("等待第三次全量签到完成超时")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestLoginPollConcurrentSameStateSingleflight 同一 state 的 10 个并发 poll
// 只应有一个真正打上游/落盘：全部返回 200 done:true，auth/token 与 login/account
// 调用次数各 == 1；后台签到完成后再次 poll 仍返回缓存且计数不增。
func TestLoginPollConcurrentSameStateSingleflight(t *testing.T) {
	u := newPanelTestUpstream(t)
	u.loginUID = "gl-concurrent-1"
	u.loginNick = "并发号"
	u.loginDomain = "workbuddy.ai"
	u.loginTokenDelay = 200 * time.Millisecond
	withMockLoginHTTP(t, u)
	p, pl := newLoginTestEnv(t, u, false)

	const state = "st-concurrent"
	addLoginSession(p, state, "global")

	const n = 10
	type result struct {
		code int
		body string
	}
	start := make(chan struct{})
	results := make(chan result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			req := httptest.NewRequest(http.MethodGet, "/panel/api/login/poll?state="+url.QueryEscape(state), nil)
			rec := httptest.NewRecorder()
			p.loginPoll(rec, req)
			results <- result{code: rec.Code, body: rec.Body.String()}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	for res := range results {
		if res.code != http.StatusOK {
			t.Fatalf("并发 loginPoll status=%d body=%s", res.code, res.body)
		}
		var resp loginPollResp
		if err := json.Unmarshal([]byte(res.body), &resp); err != nil {
			t.Fatalf("decode 并发 loginPoll: %v body=%s", err, res.body)
		}
		if !resp.Done || resp.UID != "gl-concurrent-1" {
			t.Fatalf("并发 loginPoll resp=%+v", resp)
		}
	}
	if got := u.loginTokenCount(); got != 1 {
		t.Fatalf("auth/token 调用次数=%d want 1（单飞失效）", got)
	}
	if got := u.loginAccountCount(); got != 1 {
		t.Fatalf("login/account 调用次数=%d want 1（单飞失效）", got)
	}
	if a := pl.AuthByUID("gl-concurrent-1"); a == nil {
		t.Fatal("池中应存在该 uid")
	}

	waitPoolCondition(t, pl, "gl-concurrent-1", 3*time.Second, func(st pool.Status) bool {
		return st.CheckinDone && st.Credits == 700
	}, "并发登录后台签到")
	rec, _ := doLoginPoll(t, p, state)
	if rec.Code != http.StatusOK {
		t.Fatalf("后台完成后 loginPoll status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp loginPollResp
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode 完成后 loginPoll: %v body=%s", err, rec.Body.String())
	}
	if !resp.Done || resp.UID != "gl-concurrent-1" {
		t.Fatalf("完成后 loginPoll resp=%+v", resp)
	}
	if u.loginTokenCount() != 1 || u.loginAccountCount() != 1 {
		t.Fatalf("完成后轮询不应增加上游调用: token=%d account=%d want 1/1", u.loginTokenCount(), u.loginAccountCount())
	}
}

// TestAccountCheckinMutexSkipsUpstreamWhenInflight 单号签到接入调度器签到互斥：
// 该号被占位时不再发 daily-checkin（仅刷余额），释放后再次请求正常签到并标记完成。
func TestAccountCheckinMutexSkipsUpstreamWhenInflight(t *testing.T) {
	u := newPanelTestUpstream(t)
	pl := pool.New("")
	t.Cleanup(pl.Close)
	up := newPanelTestUpstreamClient(u)
	sch := scheduler.New(scheduler.Config{Pool: pl, Upstream: up})
	p := New(Config{Version: "test", Pool: pl, Upstream: up, Scheduler: sch, AuthDir: t.TempDir()})
	const uid = "cn-acct-checkin"
	pl.Add(&auth.Auth{
		UID: uid, Nickname: "单号签到",
		AccessToken: "at-" + uid, RefreshToken: "rt-" + uid,
	})
	if !sch.TryBeginAccountCheckin(uid) {
		t.Fatal("预占签到互斥位失败")
	}

	doCheckin := func() (int, map[string]any) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/panel/api/accounts/"+uid+"/checkin", nil)
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}

	code, out := doCheckin()
	if code != http.StatusOK {
		t.Fatalf("互斥占用时 accountCheckin code=%d out=%v", code, out)
	}
	if out["checkin_done"] != false {
		t.Fatalf("互斥占用时 checkin_done=%v want false", out["checkin_done"])
	}
	if msg, _ := out["checkin_message"].(string); !strings.Contains(msg, "正在签到中") {
		t.Fatalf("互斥占用时 checkin_message=%q", msg)
	}
	if got := u.dailyCount(uid); got != 0 {
		t.Fatalf("互斥占用时不应发 daily-checkin，实际 %d 次", got)
	}
	if got := u.userResourceCount(); got < 1 {
		t.Fatalf("互斥占用时仍应刷新余额，user-resource 次数=%d want >=1", got)
	}

	sch.EndAccountCheckin(uid)
	code2, out2 := doCheckin()
	if code2 != http.StatusOK {
		t.Fatalf("释放互斥后 accountCheckin code=%d out=%v", code2, out2)
	}
	if out2["checkin_done"] != true {
		t.Fatalf("释放互斥后 checkin_done=%v want true", out2["checkin_done"])
	}
	if got := u.dailyCount(uid); got != 1 {
		t.Fatalf("释放互斥后 daily-checkin 次数=%d want 1", got)
	}
	if st, ok := pl.Status(uid); !ok || !st.CheckinDone {
		t.Fatalf("释放互斥后池内 CheckinDone 应为 true: ok=%v status=%+v", ok, st)
	}
}
