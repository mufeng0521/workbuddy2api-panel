package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/pool"
	"github.com/linguo2625469/workbuddy2api-panel/internal/prompt"
	"github.com/linguo2625469/workbuddy2api-panel/internal/redisstore"
	"github.com/linguo2625469/workbuddy2api-panel/internal/session"
	"github.com/linguo2625469/workbuddy2api-panel/internal/upstream"
	"github.com/linguo2625469/workbuddy2api-panel/internal/usage"
)

// TestMain 默认关闭聊天表格日志（chatLogEnabled=false），消除 go test 期间的 stdout 噪音。
// 断言表格行输出的测试（logging_test.go 中的 ChatLogs/LogChatRow 系列）用 withChatLog 临时开启。
func TestMain(m *testing.M) {
	chatLogEnabled = false
	os.Exit(m.Run())
}

const sseOK = "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"你好\"}}]}\n\n" +
	"data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n" +
	"data: [DONE]\n\n"

// newFakeUpstream 返回一个 ChatStream 走 fake 的 upstream.Client。
// fake 依据 Authorization 头决定行为。
func newFakeUpstream(t *testing.T, behavior func(auth string) (status int, body string, isStream bool)) *upstream.Client {
	t.Helper()
	return &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			authz := r.Header.Get("Authorization")
			status, body, isStream := behavior(authz)
			ct := "application/json"
			if isStream {
				ct = "text/event-stream"
			}
			return &http.Response{
				StatusCode: status,
				Header:     http.Header{"Content-Type": []string{ct}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		})},
		ChatBaseCN:    "https://fake.example",
		BillingBaseCN: "https://fake.example",
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// bindStore 记录粘性绑定镜像调用（不联网），供 D4 端到端断言绑定收敛到最终成功号。
type bindStore struct {
	redisstore.Noop
	mu     sync.Mutex
	binds  map[string]string
	delCnt int
}

func newBindStore() *bindStore { return &bindStore{binds: map[string]string{}} }

func (b *bindStore) SetBind(key, uid string, ttl time.Duration) {
	b.mu.Lock()
	b.binds[key] = uid
	b.mu.Unlock()
}
func (b *bindStore) DelBind(key string) {
	b.mu.Lock()
	b.delCnt++
	delete(b.binds, key)
	b.mu.Unlock()
}
func (b *bindStore) LoadBinds() map[string]string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := map[string]string{}
	for k, v := range b.binds {
		out[k] = v
	}
	return out
}
func (b *bindStore) lastUID(key string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	u, ok := b.binds[key]
	return u, ok
}

// syncBuf 线程安全的 log 捕获缓冲：handler 的日志可能来自多个 goroutine，
// 裸 bytes.Buffer 并用会在 -race 下报数据竞争。
type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogs 把标准 log 输出接到内存缓冲（本包测试无 t.Parallel，进程级 log.SetOutput
// 安全）。返回缓冲与恢复函数，调用方 defer 恢复，避免污染后续用例。
func captureLogs(t *testing.T) (*syncBuf, func()) {
	t.Helper()
	old := log.Writer()
	buf := &syncBuf{}
	log.SetOutput(buf)
	return buf, func() { log.SetOutput(old) }
}

// testPoolWith 构建一个所有账号 credits=1000 的池，并注入确定性随机源：
// randInt64N 恒返回 0 → pickWeighted 必选候选集中积分最高者（第一个）。
// 这让依赖"bad 先被选中"的轮转测试（如 TestChatRotatesOnHardCredit）完全确定，
// 不再受加权随机影响而 flake。
func testPoolWith(auths ...*auth.Auth) *pool.Pool {
	p := pool.New("")
	p.SetRandomSource(func(n int64) int64 { return 0 })
	for _, a := range auths {
		p.Add(a)
		p.SetCredits(a.UID, 1000, 0)
	}
	return p
}

// TestChatLargeBodyNoGatewayLimit 请求体无网关侧上限（max_body_mb 已移除）：
// 数 MB 的合法 body 完整读入并照常打上游，网关不再 413（超限类问题交由上游
// 自然响应，对齐上游 e34cfa4 规约）。
func TestChatLargeBodyNoGatewayLimit(t *testing.T) {
	var calls int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 200, sseOK, true
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})

	pad := strings.Repeat("a", 4<<20) // 4MB 合法 JSON 字符串值
	body := []byte(`{"model":"glm-5.2","messages":[],"pad":"` + pad + `"}`)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s (large valid body must proceed)", rec.Code, rec.Body)
	}
	if calls != 1 {
		t.Errorf("upstream calls=%d want 1", calls)
	}
}

// TestChatBadParamsFailsFastWithoutPenalty 上游 400 + Unmarshal chat params failed（11101）
// → 请求级错误：不罚账号（无冷却/无禁用/无熔断计数/无 errTotal），**且不轮转**——
// 同一 body 换号必然同样失败。端到端断言只打一次上游、直接回 400、账号完好。
func TestChatBadParamsFailsFastWithoutPenalty(t *testing.T) {
	calls := map[string]int{}
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls[authz]++
		return 400, `{"code":11101,"msg":"Unmarshal chat params failed with error: unexpected EOF"}`, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	p.SetCredits("bad", 2000, 0) // 确定性源 r=0 → 先选 bad
	p.SetCredits("good", 1000, 0)
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code=%d body=%s (want 400: request-level error must not be retried on other accounts)", rec.Code, rec.Body)
	}
	if calls["Bearer at-bad"] != 1 || calls["Bearer at-good"] != 0 {
		t.Errorf("calls=%v want bad 1 次、good 0 次（零轮转）", calls)
	}
	// 账号完好：无冷却、无禁用、无熔断计数、无 errTotal。
	st, _ := p.Status("bad")
	if st.Cooling || st.Disabled || st.ErrTotal != 0 || st.BreakerFails != 0 {
		t.Errorf("ErrBadParams must not penalize account: %+v", st)
	}
}

// TestChatQueueFullFailsFastWithoutPenalty 上游 429 + code 6021「queue.full.title」
// 是渠道级容量满载（推理集群排队打满），**不是账号问题**（2026-10-15 实案：按
// 限流逐号软冷却，2 秒绞杀整池健康号）。端到端断言：不轮转（只打一次上游）、
// 直接回 503 + upstream_busy（可重试语义）、账号零惩罚（无冷却/无熔断/无连败）。
func TestChatQueueFullFailsFastWithoutPenalty(t *testing.T) {
	calls := map[string]int{}
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls[authz]++
		return 429, `{"code":6021,"msg":"queue.full.title","requestId":"b1bc87ea3a771e835e388328713d47cf"}`, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "busy1", AccessToken: "at-busy1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "busy2", AccessToken: "at-busy2", ExpiresAt: 9999999999},
	)
	p.SetCredits("busy1", 2000, 0) // 确定性源 r=0 → 先选 busy1
	p.SetCredits("busy2", 1000, 0)
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code=%d body=%s (want 503: channel-level busy, client should back off and retry)", rec.Code, rec.Body)
	}
	if calls["Bearer at-busy1"] != 1 || calls["Bearer at-busy2"] != 0 {
		t.Errorf("calls=%v want busy1 1 次、busy2 0 次（零轮转）", calls)
	}
	// 账号完好：无冷却、无熔断计数、无连败降权。
	st, _ := p.Status("busy1")
	if st.Cooling || st.Disabled || st.ErrTotal != 0 || st.BreakerFails != 0 {
		t.Errorf("ErrUpstreamBusy must not penalize account: %+v", st)
	}
	// 响应体：上游原文透传（requestId 在场）+ upstream_busy code。
	body := rec.Body.String()
	if !strings.Contains(body, "6021") || !strings.Contains(body, "queue.full.title") {
		t.Errorf("503 message should carry upstream 6021 info: %s", body)
	}
	if !strings.Contains(body, "upstream_busy") {
		t.Errorf("503 body should carry upstream_busy code: %s", body)
	}
	if strings.Contains(body, "no_healthy_account") {
		t.Errorf("channel-busy failure must not be reported as account exhaustion: %s", body)
	}
}

// TestChatBadParams400CarriesUpstreamBody 11101 的 400 响应必须包含上游原始
// 11101 信息（含 requestId，客户端据此排查），且不再出现空洞的 no_healthy_account。
func TestChatBadParams400CarriesUpstreamBody(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 400, `{"code":11101,"msg":"Unmarshal chat params failed with error: unexpected EOF"}`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != 400 {
		t.Fatalf("code=%d body=%s (want 400)", rec.Code, rec.Body)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "11101") || !strings.Contains(body, "Unmarshal chat params failed") {
		t.Errorf("400 message should carry upstream 11101 info: %s", body)
	}
	if strings.Contains(body, "no_healthy_account") {
		t.Errorf("request-level failure must not be reported as account exhaustion: %s", body)
	}
}

// TestChatModelParamInvalidFailsFastNoRotate 上游 400 + code 11133「参数被模型提供方
// 拒绝」（线上 2026-10-16：非视觉模型收到带图请求，上游对同一 body 在所有账号上
// 均如此拒绝）→ ErrBadParams 通道：首个账号上立即 400 透传上游原文、**不轮转**
// （轮转是把确定失败的请求伪装成"暂时没号"，客户端会按可重试语义无限重试）、
// 账号零惩罚（无冷却/禁用/熔断/连败/降权）。
func TestChatModelParamInvalidFailsFastNoRotate(t *testing.T) {
	const upstreamBody = `{"code":11133,"msg":"Invalid request parameters","requestId":"x","extError":{"code":"0","message":"the request parameters were rejected by the model provider","param":"images"}}`
	calls := 0
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 400, upstreamBody, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u3", AccessToken: "at3", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up})
	reqBody := `{"model":"glm-5.2","messages":[{"role":"user","content":[{"type":"text","text":"describe"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AA=="}}]}]}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code=%d body=%s (want 400: 11133 is request-level, must not degrade to 503)", rec.Code, rec.Body)
	}
	var resp struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("resp not json: %v body=%s", err, rec.Body)
	}
	if resp.Error.Code != "bad_params" {
		t.Errorf("error.code=%q want bad_params body=%s", resp.Error.Code, rec.Body)
	}
	if !strings.Contains(resp.Error.Message, "Invalid request parameters") {
		t.Errorf("message must carry upstream 11133 text verbatim: %q", resp.Error.Message)
	}
	if strings.Contains(rec.Body.String(), "no_healthy_account") {
		t.Errorf("request-level failure must not be reported as account exhaustion: %s", rec.Body)
	}
	if calls != 1 {
		t.Errorf("upstream calls=%d want 1 (fail-fast: 11133 must not rotate accounts)", calls)
	}
	for _, uid := range []string{"u1", "u2", "u3"} {
		st, ok := p.Status(uid)
		if !ok {
			t.Fatalf("status %s missing", uid)
		}
		if st.Cooling || st.Disabled || st.ErrTotal != 0 || st.BreakerFails != 0 ||
			st.ConsecutiveFails != 0 || !st.DegradeUntil.IsZero() {
			t.Errorf("account %s must stay clean after 11133 (no cooling/degrade/breaker): %+v", uid, st)
		}
	}
}

func TestChatNonStreamAggregates(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz != "Bearer at1" {
			t.Errorf("auth=%q", authz)
		}
		return 200, sseOK, true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("resp not json: %v body=%s", err, rec.Body)
	}
	if resp["object"] != "chat.completion" {
		t.Errorf("object=%v", resp["object"])
	}
	msg := resp["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if msg["content"] != "你好" {
		t.Errorf("content=%q", msg["content"])
	}
	st, ok := h.cfg.Pool.Status("u1")
	if !ok {
		t.Fatal("account status missing")
	}
	if st.TokenUsage.RequestCount != 1 || st.TokenUsage.UsageCount != 1 ||
		st.TokenUsage.PromptTokens != 1 || st.TokenUsage.CompletionTokens != 1 || st.TokenUsage.TotalTokens != 2 {
		t.Errorf("token usage=%+v", st.TokenUsage)
	}
	if st.TokenUsage.LastLatencyMs < 1 || st.TokenUsage.LastTokensPerSecond == nil || *st.TokenUsage.LastTokensPerSecond <= 0 {
		t.Errorf("latest performance=%+v", st.TokenUsage)
	}
}

func TestChatStreamPassthrough(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, sseOK, true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Errorf("ct=%q", ct)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "你好") || !strings.Contains(body, "data: [DONE]") {
		t.Errorf("body=%q", body)
	}
	st, ok := h.cfg.Pool.Status("u1")
	if !ok {
		t.Fatal("account status missing")
	}
	if st.TokenUsage.RequestCount != 1 || st.TokenUsage.UsageCount != 1 ||
		st.TokenUsage.PromptTokens != 1 || st.TokenUsage.CompletionTokens != 1 || st.TokenUsage.TotalTokens != 2 {
		t.Errorf("token usage=%+v", st.TokenUsage)
	}
	if st.TokenUsage.LastLatencyMs < 1 || st.TokenUsage.LastTokensPerSecond == nil || *st.TokenUsage.LastTokensPerSecond <= 0 {
		t.Errorf("latest performance=%+v", st.TokenUsage)
	}
}

func TestChatRecordsCreditForStreamAndSync(t *testing.T) {
	const sseCredit = "data: {\"id\":\"chatcmpl-credit\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"}}],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":6,\"total_tokens\":10,\"credit\":1.25}}\n\n" +
		"data: [DONE]\n\n"
	for _, stream := range []bool{false, true} {
		name := "sync"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			up := newFakeUpstream(t, func(string) (int, string, bool) {
				return 200, sseCredit, true
			})
			rec := usage.New("")
			h := NewHandler(Config{
				Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
				Upstream: up,
				Usage:    rec,
			})
			body := `{"model":"glm-5.2","messages":[]}`
			if stream {
				body = `{"model":"glm-5.2","stream":true,"messages":[]}`
			}
			recorder := httptest.NewRecorder()
			h.ServeHTTP(recorder, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
			if recorder.Code != http.StatusOK {
				t.Fatalf("code=%d body=%s", recorder.Code, recorder.Body)
			}
			s := rec.Snapshot(24, nil)
			if s.Totals.Credits != 1.25 || s.Totals.CreditSamples != 1 || s.Totals.CreditTokens != 10 || s.Totals.CreditsPer1MTokens != 125000 {
				t.Fatalf("usage totals = %+v, want credit=1.25 tokens=10 ratio=125000", s.Totals)
			}
			if len(s.CreditByAccount) != 1 || s.CreditByAccount[0].Key != "u1" ||
				len(s.CreditByModel) != 1 || s.CreditByModel[0].Key != "glm-5.2" {
				t.Fatalf("credit dimensions = %+v / %+v", s.CreditByAccount, s.CreditByModel)
			}
		})
	}
}

func TestChatRotatesOnHardCredit(t *testing.T) {
	calls := map[string]int{}
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls[authz]++
		if authz == "Bearer at-bad" {
			return 402, `{"code":1,"msg":"余额不足"}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	// 让 bad 积分更高被先选中
	p.SetCredits("bad", 2000, 0)
	p.SetCredits("good", 1000, 0)
	h := NewHandler(Config{Pool: p, Upstream: up, SoftCooldown: time.Minute})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if calls["Bearer at-bad"] != 1 || calls["Bearer at-good"] != 1 {
		t.Errorf("calls=%v", calls)
	}
	st, _ := p.Status("bad")
	if !st.Cooling || st.Reason == "" {
		t.Errorf("bad account should be cooling: %+v", st)
	}
	if st.TokenUsage.RequestCount != 1 || st.TokenUsage.UsageCount != 0 {
		t.Errorf("bad token usage=%+v", st.TokenUsage)
	}
	good, _ := p.Status("good")
	if good.TokenUsage.RequestCount != 1 || good.TokenUsage.TotalTokens != 2 {
		t.Errorf("good token usage=%+v", good.TokenUsage)
	}
}

// TestChatSoftCoolsOnRateLimitBody 端到端回归 issue #28：上游用非 429 状态码
// （400 + 限流文案）表达模型侧限流时，该账号必须进入 CoolSoft 冷却，而不是只换号。
// 修复前 Classify 归 ErrClient → applyErrorPolicy 走 default 分支只换号不罚，
// 账号留在可用池里，下一个请求仍会被选中。
func TestChatSoftCoolsOnRateLimitBody(t *testing.T) {
	calls := map[string]int{}
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls[authz]++
		if authz == "Bearer at-bad" {
			return 400, `{"code":1,"msg":"The model provider is rate-limiting requests. Please wait a moment and try again."}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	// 让 bad 积分更高被先选中（与 TestChatRotatesOnHardCredit 同一确定性手法）。
	p.SetCredits("bad", 2000, 0)
	p.SetCredits("good", 1000, 0)
	const soft = 45 * time.Second
	// softJitterCap：软冷却退避上限 = 基数 +0~10% 正向抖动（jitterUpSoft 只加不减）
	// 向上取整留余量——45s × 1.1 = 49.5s → 51s。
	const softJitterCap = 51
	h := NewHandler(Config{Pool: p, Upstream: up, SoftCooldown: soft})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if calls["Bearer at-bad"] != 1 || calls["Bearer at-good"] != 1 {
		t.Errorf("calls=%v want bad/good 各 1 次", calls)
	}
	st, _ := p.Status("bad")
	if !st.Cooling || st.CoolKind != "soft_rate" {
		t.Fatalf("bad 应进入 soft_rate 冷却: %+v", st)
	}
	// 冷却时长取自注入的 SoftCooldown（上限含 +10% 正向抖动），不依赖真实等待。
	if st.CoolRemaining <= 0 || st.CoolRemaining > softJitterCap {
		t.Errorf("cool_remaining_sec=%d want in (0,%d]", st.CoolRemaining, softJitterCap)
	}

	// 冷却生效：同一账号在冷却期内不得再被选中。
	before := calls["Bearer at-bad"]
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec2.Code != 200 {
		t.Fatalf("second code=%d body=%s", rec2.Code, rec2.Body)
	}
	if calls["Bearer at-bad"] != before {
		t.Errorf("冷却中的账号不应再次被选中: calls=%v", calls)
	}
}

func TestApplyErrorPolicySoftRateExponentialBackoff(t *testing.T) {
	// 吸收上游语义：带解析重置时间的 body 对齐墙钟；无时间文案走有界退避，且
	// **冷却中的重复触发不堆加**（旧「每次都翻倍」正是全池被推到 2h 封顶的元凶）。
	// 跨冷却期的堆加语义由 pool 包 CooldownSoftRate 测试覆盖；此处锚定 handler 侧
	// 的调用形态：连续 3 次软限流错误 → 首次 600s，后续不延长。
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1"})
	h := NewHandler(Config{Pool: p, SoftCooldown: 600 * time.Second})

	for i := 1; i <= 3; i++ {
		h.applyErrorPolicy("u1", upstream.ErrSoftRate, "", "", nil)
		st, _ := p.Status("u1")
		if !st.Cooling || st.CoolKind != "soft_rate" {
			t.Fatalf("call %d: 应为 soft_rate 冷却: %+v", i, st)
		}
		if st.SoftStreak != 1 {
			t.Errorf("call %d: 冷却中兜底探测不应推进 soft_streak, got %d", i, st.SoftStreak)
		}
		// 上限 660 = 600s + 10% 正向抖动（jitterUpSoft 只加不减）；不堆加。
		if st.CoolRemaining < 600-3 || st.CoolRemaining > 660 {
			t.Errorf("call %d: cool_remaining_sec=%d want ~600（不堆加，含 ≤10%% 抖动）", i, st.CoolRemaining)
		}
	}
}

func TestApplyErrorPolicyNotFoundUsesFixedBase(t *testing.T) {
	// 404 分流：偶发上游 404 的冷却基数固定 60s（notFoundCooldown），不取 soft_rate
	// 的 600s 基数，也不受其配置值影响。Cooldown 重构后 404 是固定时长冷却
	//（不堆加、不喂熔断），成功后自然到期恢复。
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1"})
	h := NewHandler(Config{Pool: p, SoftCooldown: 20 * time.Minute}) // soft_rate 配得很大，验证 404 不受其影响

	notFoundSec := int64(notFoundCooldown / time.Second)
	for i := 1; i <= 3; i++ {
		h.applyErrorPolicy("u1", upstream.ErrNotFound, "", "", nil)
		st, _ := p.Status("u1")
		if !st.Cooling || st.CoolKind != "soft_rate" {
			t.Fatalf("call %d: 应为 soft 冷却: %+v", i, st)
		}
		if st.SoftStreak != 0 {
			t.Errorf("call %d: 404 固定冷却不应推进 soft_streak, got %d", i, st.SoftStreak)
		}
		// 基数取自 notFoundCooldown（60s）而非注入的 soft_rate（20m），且重复触发不延长。
		if st.CoolRemaining < notFoundSec-3 || st.CoolRemaining > notFoundSec {
			t.Errorf("call %d: 404 cool_remaining_sec=%d want ~%d（固定基数 %ds，非 soft_rate）",
				i, st.CoolRemaining, notFoundSec, notFoundSec)
		}
	}
}

// TestApplyErrorPolicy14017UsesFixedCooldown 14017（trial not activated）护栏：冷却基数
// 用独立常量 accountFaultCooldown（10m），不随 soft_rate 配置联动——恢复依赖用户完成
// register（人工动作），不是限流退避，随 soft_rate 缩短是意外耦合。
func TestApplyErrorPolicy14017UsesFixedCooldown(t *testing.T) {
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1"})
	h := NewHandler(Config{Pool: p, SoftCooldown: 5 * time.Second}) // soft_rate 配得很小，验证 14017 不受其影响

	body := `{"code":14017,"msg":"trial not activated"}`
	fixedSec := int64(accountFaultCooldown / time.Second)
	for i := 1; i <= 2; i++ {
		h.applyErrorPolicy("u1", upstream.ErrAccountFault, body, "", nil)
		st, _ := p.Status("u1")
		if !st.Cooling || st.CoolKind != "soft_rate" {
			t.Fatalf("call %d: 14017 应保持 soft 冷却（不 Disable）: %+v", i, st)
		}
		// 基数取自 accountFaultCooldown（600s）而非注入的 soft_rate（5s）。
		if st.CoolRemaining < fixedSec-3 || st.CoolRemaining > fixedSec {
			t.Errorf("call %d: 14017 cool_remaining_sec=%d want ~%d（固定基数 %ds，非 soft_rate 5s）",
				i, st.CoolRemaining, fixedSec, fixedSec)
		}
	}
}

// TestApplyErrorPolicyChannelRefusedDoesNotDisable 11128 与 11140 的 msg 同为
// "request illegal"，但语义相反：
//   - 11128 通道校验失败 → 账号健康（官方客户端可正常使用），不得禁用/冷却；
//   - 11140 账号被上游限制 → 硬禁用，等用户在 WorkBuddy 申诉解除；
//   - 11140 的模型级限流变体 → 仍是软限流，不能误禁用。
//
// 回归点：只看文案的旧实现会把 11128 判成账号封禁，硬禁用健康账号（issue 1849
// 同款误伤：用户官方客户端能用，面板里却被标成 banned）。
func TestApplyErrorPolicyChannelRefusedDoesNotDisable(t *testing.T) {
	cases := []struct {
		name         string
		body         string
		kind         upstream.ErrKind
		wantDisabled bool
		wantCooling  bool
	}{
		{"11128 channel refused", `{"code":"11-128","msg":"request illegal","displayTips":{"en":"This call failed channel verification, possibly because it was not sent from an official client."}}`, upstream.ErrChannelRefused, false, false},
		{"11140 account restricted", `{"code":11140,"msg":"request illegal"}`, upstream.ErrAccountFault, true, false},
		{"11140 rate-limiting variant", `{"code":11140,"msg":"The model provider is rate-limiting requests."}`, upstream.ErrSoftRate, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := upstream.Classify(400, tc.body); got != tc.kind {
				t.Fatalf("Classify=%v want %v", got, tc.kind)
			}
			p := pool.New("")
			p.Add(&auth.Auth{UID: "u1"})
			h := NewHandler(Config{Pool: p})
			h.applyErrorPolicy("u1", tc.kind, tc.body, "glm-5.2", nil)
			st, _ := p.Status("u1")
			if st.Disabled != tc.wantDisabled {
				t.Errorf("disabled=%v want %v (%+v)", st.Disabled, tc.wantDisabled, st)
			}
			if st.Cooling != tc.wantCooling {
				t.Errorf("cooling=%v want %v (%+v)", st.Cooling, tc.wantCooling, st)
			}
			if !tc.wantDisabled && st.ErrTotal != 0 {
				t.Errorf("不罚号路径不应累计错误计数: err_total=%d", st.ErrTotal)
			}
		})
	}
}

// TestNewHandlerSoftCooldownDefault 端到端：未注入 SoftCooldown 时基数回落到 600s（原为 60s）。
func TestNewHandlerSoftCooldownDefault(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz == "Bearer at-bad" {
			return 429, `{"code":1,"msg":"rate limit"}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	p.SetCredits("bad", 2000, 0)
	p.SetCredits("good", 1000, 0)
	h := NewHandler(Config{Pool: p, Upstream: up}) // 不注入 SoftCooldown

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	st, _ := p.Status("bad")
	if !st.Cooling || st.CoolKind != "soft_rate" {
		t.Fatalf("bad 应进入 soft_rate 冷却: %+v", st)
	}
	// 上限 660 = 600s + 10% 正向抖动（jitterUpSoft 只加不减）。
	if st.CoolRemaining <= 599 || st.CoolRemaining > 660 {
		t.Errorf("default soft cooldown cool_remaining_sec=%d want 600", st.CoolRemaining)
	}
}

// TestChatStickyFollowsFinalSuccess 端到端验证 D4：粘性号失败换号成功后，会话绑定收敛到成功号。
func TestChatStickyFollowsFinalSuccess(t *testing.T) {
	st := newBindStore()
	sess := session.New(session.Config{
		TTL:       time.Minute,
		Store:     st,
		Available: func() []string { return []string{"bad", "good"} },
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	// 先把会话预绑定到 bad（模拟历史粘性），bad 失败、good 成功 → 绑定应切到 good。
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz == "Bearer at-bad" {
			return 500, `{"code":500}`, false
		}
		return 200, sseOK, true
	})
	h := NewHandler(Config{
		Pool:         p,
		Upstream:     up,
		Session:      sess,
		SoftCooldown: time.Minute,
	})
	// 预绑定：sess.Bind("conv-1", "bad")，然后请求体带同 conversation_id。
	sess.Bind("conv-1", "bad")
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[],"metadata":{"conversation_id":"conv-1"}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	// 绑定必须收敛到最终成功的 good。
	if uid, ok := st.lastUID("conv-1"); !ok || uid != "good" {
		t.Fatalf("sticky binding should follow final success to good, got %s ok=%v (binds=%v)", uid, ok, st.binds)
	}
}

// TestChatStickySuccessKeepsBinding 粘性号直接成功 → 绑定不变（仍为该号）。
func TestChatStickySuccessKeepsBinding(t *testing.T) {
	st := newBindStore()
	sess := session.New(session.Config{
		TTL:       time.Minute,
		Store:     st,
		Available: func() []string { return []string{"good"} },
	})
	p := testPoolWith(&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999})
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, sseOK, true
	})
	h := NewHandler(Config{Pool: p, Upstream: up, Session: sess, SoftCooldown: time.Minute})
	sess.Bind("conv-1", "good")
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[],"metadata":{"conversation_id":"conv-1"}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if uid, ok := st.lastUID("conv-1"); !ok || uid != "good" {
		t.Fatalf("binding should stay good after success, got %s ok=%v", uid, ok)
	}
}

// TestChatStickyFullFallsBackToRotation 端到端验证 C3 语义：粘性号满载不可用时，
// 请求在同一轮内解绑并回落普通轮换选中健康账号，绑定收敛到最终成功号——而非空耗一轮。
func TestChatStickyFullFallsBackToRotation(t *testing.T) {
	st := newBindStore()
	sess := session.New(session.Config{
		TTL:       time.Minute,
		Store:     st,
		Available: func() []string { return []string{"bad", "good"} },
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	// bad 占满唯一在途名额：PickByUID 将返回 nil（healthy 但 inFlight 满）→ 解绑 + 回落轮换。
	p.SetMaxInFlight(1)
	p.Acquire("bad")

	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, sseOK, true
	})
	h := NewHandler(Config{
		Pool:         p,
		Upstream:     up,
		Session:      sess,
		SoftCooldown: time.Minute,
	})
	sess.Bind("conv-1", "bad")
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[],"metadata":{"conversation_id":"conv-1"}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	// 满载粘性号被解绑，绑定收敛到最终成功号 good。
	if uid, ok := st.lastUID("conv-1"); !ok || uid != "good" {
		t.Fatalf("sticky binding should fall back to good, got %s ok=%v (binds=%v)", uid, ok, st.binds)
	}
	p.Release("bad")
}

// TestStickyUnbindLogsOnUnavailable 粘性号不可用（冷却 → PickByUIDForModel 返回 nil）：
// 请求解绑该会话并回落轮换成功，同时打一条 reason=unavailable 的观测 WARN。
func TestStickyUnbindLogsOnUnavailable(t *testing.T) {
	st := newBindStore()
	sess := session.New(session.Config{
		TTL:   time.Minute,
		Store: st,
		// 会话侧 Available 是静态列表：粘性号在会话路由里仍"可用"，
		// 不可用判定发生在池侧 PickByUIDForModel（正是要观测的静默解绑点）。
		Available: func() []string { return []string{"sticky01", "good"} },
	})
	p := testPoolWith(
		&auth.Auth{UID: "sticky01", AccessToken: "at-sticky", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, sseOK, true
	})
	h := NewHandler(Config{Pool: p, Upstream: up, Session: sess, SoftCooldown: time.Minute})
	sess.Bind("conv-unbind", "sticky01")
	p.Cooldown("sticky01", pool.CoolSoft, time.Minute, "test cooling")

	buf, restore := captureLogs(t)
	defer restore()
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[],"metadata":{"conversation_id":"conv-unbind"}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	logs := buf.String()

	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	// 截断口径：sess = 会话键前 8 字节，acct = uid 前 8 位。
	if !strings.Contains(logs, "WARN: [server] sticky unbind sess=conv-unb acct=sticky01 reason=unavailable") {
		t.Fatalf("want sticky unbind WARN reason=unavailable, got logs: %s", logs)
	}

	// 会话键是客户端可控自由文本：内嵌 \n 不得把 WARN 拆成两行，ESC 不得进入日志。
	// 该键恰 8 字节（截断不动），\n 与 ESC 应被替成 '?'。
	bound := "a\nb\x1b[31m"
	sess.Bind(bound, "sticky01")
	req2 := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(
		`{"model":"glm-5.2","messages":[],"metadata":{"conversation_id":"a\nb\u001b[31m"}}`))
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	logs = buf.String()

	if rec2.Code != 200 {
		t.Fatalf("control-char request: code=%d body=%s", rec2.Code, rec2.Body)
	}
	var unbindLines []string
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "sticky unbind") {
			unbindLines = append(unbindLines, line)
		}
	}
	if len(unbindLines) != 2 {
		t.Fatalf("want exactly 2 sticky unbind lines (one per request), got %d: %q", len(unbindLines), unbindLines)
	}
	if !strings.Contains(unbindLines[1], "sess=a?b?[31m acct=sticky01 reason=unavailable") {
		t.Errorf("control chars must be sanitized to '?' on a single line, got: %q", unbindLines[1])
	}
	if strings.ContainsAny(unbindLines[1], "\x1b\r") {
		t.Errorf("control chars leaked into log line: %q", unbindLines[1])
	}
}

// TestStickyUnbindLogNotEmittedOnPlainRotation 普通轮转（未配置 Session，无粘性/无解绑）：
// 失败换号路径照常走，但 sticky unbind 只在真解绑时打，此处不得出现该行。
func TestStickyUnbindLogNotEmittedOnPlainRotation(t *testing.T) {
	var bad, good int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz == "Bearer at-bad" {
			bad++
			return 500, `{"code":500}`, false
		}
		good++
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	p.SetCredits("bad", 2000, 0) // bad 积分高，确定性随机源 → 先被选中
	p.SetCredits("good", 1000, 0)
	h := NewHandler(Config{Pool: p, Upstream: up, SoftCooldown: time.Minute})

	buf, restore := captureLogs(t)
	defer restore()
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[],"metadata":{"conversation_id":"conv-plain"}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	logs := buf.String()

	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	// 正向控制：失败换号确实发生（bad 失败 → good 成功），负向断言非空跑。
	if bad != 1 || good != 1 {
		t.Fatalf("want rotation bad=1 good=1, got bad=%d good=%d", bad, good)
	}
	if strings.Contains(logs, "sticky unbind") {
		t.Fatalf("plain rotation must not log sticky unbind, got logs: %s", logs)
	}
}

// TestStickyUnbindLogsOnRequestFailed 粘性号上游失败（fail 闭包解绑）：
// 打一条 reason=request_failed 的观测 WARN，随后轮换换号成功。
func TestStickyUnbindLogsOnRequestFailed(t *testing.T) {
	st := newBindStore()
	sess := session.New(session.Config{
		TTL:       time.Minute,
		Store:     st,
		Available: func() []string { return []string{"bad", "good"} },
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz == "Bearer at-bad" {
			return 500, `{"code":500}`, false
		}
		return 200, sseOK, true
	})
	h := NewHandler(Config{Pool: p, Upstream: up, Session: sess, SoftCooldown: time.Minute})
	sess.Bind("conv-failed", "bad")

	buf, restore := captureLogs(t)
	defer restore()
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[],"metadata":{"conversation_id":"conv-failed"}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	logs := buf.String()

	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if !strings.Contains(logs, "WARN: [server] sticky unbind sess=conv-fai acct=bad reason=request_failed") {
		t.Fatalf("want sticky unbind WARN reason=request_failed, got logs: %s", logs)
	}
}

// TestStickyUnbindLogsOnRealmMismatch 粘性号 realm 与请求前缀不符（cn 请求钉在 global 号上）：
// 解绑并打 reason=realm 的观测 WARN；本域无号且跨域回退开关关闭 → 503。
func TestStickyUnbindLogsOnRealmMismatch(t *testing.T) {
	enableGlobalRealm(t)
	st := newBindStore()
	sess := session.New(session.Config{
		TTL:       time.Minute,
		Store:     st,
		Available: func() []string { return []string{"g1"} },
	})
	p := testPoolWith(globalAcct("g1", "at-g1"))
	up := realmFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, sseOK, true
	})
	h := NewHandler(Config{Pool: p, Upstream: up, Session: sess, SoftCooldown: time.Minute})
	sess.Bind("conv-realm", "g1")

	buf, restore := captureLogs(t)
	defer restore()
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[],"metadata":{"conversation_id":"conv-realm"}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	logs := buf.String()

	if rec.Code != 503 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if !strings.Contains(logs, "WARN: [server] sticky unbind sess=conv-rea acct=g1 reason=realm") {
		t.Fatalf("want sticky unbind WARN reason=realm, got logs: %s", logs)
	}
}

func TestChatHardCreditCooldownUntilNextDay4AM(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz == "Bearer at-bad" {
			return 402, `{"code":1,"msg":"余额不足"}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	p.SetCredits("bad", 2000, 0) // bad 积分高，确定性源 → 先被选中
	p.SetCredits("good", 1000, 0)
	h := NewHandler(Config{Pool: p, Upstream: up})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	st, ok := p.Status("bad")
	if !ok || !st.Cooling {
		t.Fatalf("bad should be cooling: %+v ok=%v", st, ok)
	}
	if st.Reason != "余额不足" {
		t.Errorf("reason=%q", st.Reason)
	}
	// 硬信贷冷却必须是次日 04:00，而不是固定 12h/配置时长。
	if st.Until.Hour() != 4 {
		t.Errorf("until hour=%d want 4 (next-day 04:00)", st.Until.Hour())
	}
	// 距次日 04:00 最长 28h（凌晨 00:00~04:00 间运行时 now→次日 04:00 跨度 > 24h，属正常）。
	if d := time.Until(st.Until); d <= 0 || d > 28*time.Hour {
		t.Errorf("until %v not within (0,28h]: %v", st.Until, d)
	}
	// 立即换号成功：good 被选中。
	stGood, _ := p.Status("good")
	if stGood.Cooling || stGood.Disabled {
		t.Errorf("good should stay healthy: %+v", stGood)
	}
}

func TestChat429Code14018UsesHardCreditCooldown(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz == "Bearer at-bad" {
			return 429, `{"code":14018,"msg":"Credits exhausted"}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	p.SetCredits("bad", 2000, 2000)
	p.SetCredits("good", 1000, 1000)
	h := NewHandler(Config{Pool: p, Upstream: up, SoftCooldown: time.Minute})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
	st, ok := p.Status("bad")
	if !ok || !st.Cooling {
		t.Fatalf("14018 account should be cooling: %+v ok=%v", st, ok)
	}
	if st.Reason != "余额不足" || st.Until.Hour() != 4 {
		t.Fatalf("14018 should use hard-credit cooldown, got reason=%q until=%v", st.Reason, st.Until)
	}
	if got := p.Pick(); got == nil || got.UID != "good" {
		t.Fatalf("hard-cooled 14018 account must not be fallback-picked, got %+v", got)
	}
}

// TestChat6004ModelResetCoolsToParsedTime 端到端回归 issue #31：上游 429 + code 6004
// +「将在 … 重置」→ 冷却 until 精确等于解析时间（而非 600s 固定基数/指数退避），
// 且记录触发模型 → 同模型请求仍被冷却、切模型请求按豁免可选。
func TestChat6004ModelResetCoolsToParsedTime(t *testing.T) {
	// 用未来 5 分钟的重置时间（wall-clock）构造上游响应。
	reset := time.Now().Add(5 * time.Minute)
	ts := reset.In(upstream.SoftRateResetLoc()).Format("2006-01-02 15:04:05")
	var calls int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		if authz == "Bearer at-bad" {
			return 429, `{"code":6004,"msg":"将在 ` + ts + ` UTC+8 重置"}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	p.SetCredits("bad", 2000, 0)
	p.SetCredits("good", 1000, 0)
	// 隔离对 breaker 的干扰：熔断阈值默认 3，一次失败不触发。
	h := NewHandler(Config{Pool: p, Upstream: up})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.3","messages":[]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s (want 200 after rotate to good)", rec.Code, rec.Body)
	}
	// bad 已进入 6004 模型级独立冷却：账号级不 cooling，台账单行 until ≈ reset。
	st, _ := p.Status("bad")
	if st.Cooling {
		t.Fatalf("6004-with-reset should NOT set account-level cooling: %+v", st)
	}
	if len(st.RateLimitedModels) != 1 || st.RateLimitedModels[0].Model != "glm-5.3" {
		t.Fatalf("want single model ledger row glm-5.3: %+v", st.RateLimitedModels)
	}
	if d := st.RateLimitedModels[0].Until.Sub(reset); d < -time.Second || d > time.Second {
		t.Errorf("model until=%v want ~reset=%v (diff %v)", st.RateLimitedModels[0].Until, reset, d)
	}
	// 记录触发模型（bad 池内 private 字段需经 Status 不可见，改用行为断言）：
	// 同模型 glm-5.3 的请求不应选中 bad（仍冷却）；
	// 不同模型 hy3-x 的请求应豁免冷却选中 bad（最高分）。
	p.SetRandomSource(func(n int64) int64 { return 0 })
	same := p.PickExcludingForModel(nil, "glm-5.3")
	if same == nil || same.UID != "good" {
		t.Fatalf("same-model pick should skip bad (still cooling), got %+v", same)
	}
	diff := p.PickExcludingForModel(nil, "hy3-x")
	if diff == nil || diff.UID != "bad" {
		t.Fatalf("different-model pick should bypass bad soft cooling, got %+v", diff)
	}
}

// TestChat6004WithoutResetFallsBackToBackoff 6004 无时间文案 → 退回 600s 基数软冷却
// （现状不变）。
func TestChat6004WithoutResetFallsBackToBackoff(t *testing.T) {
	var calls int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		if authz == "Bearer at-bad" {
			return 429, `{"code":6004,"msg":"model usage limit exceeded"}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	p.SetCredits("bad", 2000, 0)
	p.SetCredits("good", 1000, 0)
	h := NewHandler(Config{Pool: p, Upstream: up, SoftCooldown: time.Minute})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.3","messages":[]}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	st, _ := p.Status("bad")
	if !st.Cooling || st.CoolKind != "soft_rate" {
		t.Fatalf("bad should be soft cooling: %+v", st)
	}
	// 冷却时长 = 注入 soft 基数(60s) + ≤10% 正向抖动（jitterUpSoft），非解析时间（无重置文案）。
	if st.CoolRemaining <= 0 || st.CoolRemaining > 66 {
		t.Errorf("cool_remaining_sec=%d want ~60 (soft base, not parsed)", st.CoolRemaining)
	}
	if len(st.RateLimitedModels) != 1 || st.RateLimitedModels[0].Model != "glm-5.3" || st.RateLimitedModels[0].Kind != "rate_limit" {
		t.Fatalf("rate-limited models=%+v, want audit row for glm-5.3", st.RateLimitedModels)
	}
}

func TestChatAllUnavailableReturns503(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 402, `{"code":1,"msg":"余额不足"}`, false
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 503 {
		t.Errorf("code=%d body=%s", rec.Code, rec.Body)
	}
	var e map[string]any
	json.Unmarshal(rec.Body.Bytes(), &e)
	if e["error"] == nil {
		t.Errorf("want error envelope: %s", rec.Body)
	}
}

func TestChatSessionDeadDisables(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 401, `{"code":12153,"msg":"Offline user session not found"}`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 503 {
		t.Errorf("code=%d", rec.Code)
	}
	st, _ := p.Status("u1")
	if !st.Disabled {
		t.Errorf("account should be disabled: %+v", st)
	}
}

func TestChatTransportErrorDoesNotPenalize(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, errors.New("connection refused")
		})},
		ChatBaseCN:    "https://fake.example",
		BillingBaseCN: "https://fake.example",
	}
	// 传输错误不喂熔断计数：一次 transport error 不应累计 errTotal 也不应熔断。
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != 503 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	st, _ := p.Status("u1")
	if st.Cooling || st.ErrTotal != 0 {
		t.Fatalf("transport error should not penalize account: %+v", st)
	}
}

func TestChatHTTP5xxPenalizes(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	// 熔断阈值 1：一次 5xx 即触发熔断（连续失败语义并入熔断器）。
	p.SetBreaker(1, time.Hour, time.Hour)
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 500, `{"code":500}`, false
	})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != 503 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	st, _ := p.Status("u1")
	if !st.Cooling {
		t.Fatalf("http 5xx should trip breaker (cooling) with threshold=1: %+v", st)
	}
}

func TestChatHTTP4xxClientDoesNotPenalize(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 400, `{"code":400,"msg":"bad request"}`, false
	})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != 503 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	st, _ := p.Status("u1")
	if st.Cooling || st.ErrTotal != 0 {
		t.Fatalf("generic 4xx should not penalize account: %+v", st)
	}
}

// TestChatModelForbiddenByAccountTypeReturns400 复现 global:gpt-5.6-sol 在免费账号上
// 的 11158：网关应仅轮转 global 域、写 (账号,模型) 避让，最终返回明确的 400
// model_unavailable，而不是被 CN 账号掩盖成 503 no_healthy_account。
func TestChatModelForbiddenByAccountTypeReturns400(t *testing.T) {
	var calls int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 400, `{"code":11158,"msg":"model [gpt-5.6-sol] is not allowed for user type [personal_free_user]","requestId":"req-11158"}`, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "cn1", Domain: "www.codebuddy.cn", AccessToken: "at-cn", ExpiresAt: 9999999999},
		&auth.Auth{UID: "g1", Domain: "www.workbuddy.ai", AccessToken: "at-global", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"global:gpt-5.6-sol","messages":[]}`)))

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code=%d want 400 body=%s", rec.Code, rec.Body)
	}
	if calls != 1 {
		t.Fatalf("calls=%d want 1（只能尝试 global 账号，不能跨域轮转）", calls)
	}
	var resp struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("bad response JSON: %v body=%s", err, rec.Body)
	}
	if resp.Error.Code != "model_unavailable" {
		t.Errorf("error.code=%q want model_unavailable", resp.Error.Code)
	}
	if !strings.Contains(resp.Error.Message, "11158") {
		t.Errorf("响应应透传上游 11158 原文: %q", resp.Error.Message)
	}
	if st := p.ModelBlockedForRealm("gpt-5.6-sol", "global"); !st.Blocked || st.Count != 1 {
		t.Fatalf("global 账号应写入模型级避让: %+v", st)
	}
}

func TestModelsEndpoint(t *testing.T) {
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}), Upstream: upstream.New()})
	req := httptest.NewRequest("GET", "/v1/models", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	var resp map[string]any
	json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["object"] != "list" {
		t.Errorf("object=%v", resp["object"])
	}
	data := resp["data"].([]any)
	if len(data) < 5 {
		t.Errorf("models count=%d", len(data))
	}
	found := false
	for _, m := range data {
		if m.(map[string]any)["id"] == "cn:glm-5.2" {
			found = true
		}
	}
	if !found {
		t.Error("cn:glm-5.2 missing")
	}
}

func TestModelsDynamic(t *testing.T) {
	// 清缓存
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	// 假上游返回动态模型（含 agents + maxInputTokens/maxOutputTokens + reasoning 档位）
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, `{"code":0,"data":{"models":[{"id":"dyn-model-a","maxInputTokens":65536,"maxOutputTokens":8192,"reasoning":{"effort":"medium","supportedEfforts":["low","medium","high"]}},{"id":"dyn-model-b","maxInputTokens":131072,"maxOutputTokens":16384},{"id":"glm-9.9","maxInputTokens":262144,"maxOutputTokens":32768}],"agents":[{"name":"cli","models":["dyn-model-a","dyn-model-b","glm-9.9"]}]}}`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	var resp map[string]any
	json.Unmarshal(rec.Body.Bytes(), &resp)
	data := resp["data"].([]any)
	if len(data) != 3 {
		t.Fatalf("want 3 dynamic models, got %d: %v", len(data), data)
	}
	ids := map[string]bool{}
	for _, m := range data {
		ids[m.(map[string]any)["id"].(string)] = true
	}
	if !ids["cn:dyn-model-a"] || !ids["cn:glm-9.9"] {
		t.Errorf("dynamic ids missing: %v", ids)
	}

	// 断言字段映射：maxInputTokens → context_length，maxOutputTokens → max_output_tokens
	for _, m := range data {
		mm := m.(map[string]any)
		switch mm["id"] {
		case "dyn-model-a":
			if mm["context_length"].(float64) != 65536 {
				t.Errorf("dyn-model-a context_length=%v want 65536", mm["context_length"])
			}
			if mm["max_output_tokens"].(float64) != 8192 {
				t.Errorf("dyn-model-a max_output_tokens=%v want 8192", mm["max_output_tokens"])
			}
			// reasoning 档位透出：supported_efforts + default_effort
			efforts, _ := mm["supported_efforts"].([]any)
			if len(efforts) != 3 || efforts[0] != "low" {
				t.Errorf("dyn-model-a supported_efforts=%v", mm["supported_efforts"])
			}
			if mm["default_effort"] != "medium" {
				t.Errorf("dyn-model-a default_effort=%v want medium", mm["default_effort"])
			}
		case "dyn-model-b":
			// 上游未返回 reasoning → 两个档位字段都省略（客户端按自身默认）
			if _, has := mm["supported_efforts"]; has {
				t.Errorf("dyn-model-b supported_efforts should be omitted, got %v", mm["supported_efforts"])
			}
			if _, has := mm["default_effort"]; has {
				t.Errorf("dyn-model-b default_effort should be omitted")
			}
		case "glm-9.9":
			if mm["context_length"].(float64) != 262144 {
				t.Errorf("glm-9.9 context_length=%v want 262144", mm["context_length"])
			}
			if mm["max_output_tokens"].(float64) != 32768 {
				t.Errorf("glm-9.9 max_output_tokens=%v want 32768", mm["max_output_tokens"])
			}
		}
	}

	// 第二次调用走缓存（把上游关掉也成功）
	dynamicModelsCache.RLock()
	cached := len(dynamicModelsCache.ids)
	dynamicModelsCache.RUnlock()
	if cached != 3 {
		t.Errorf("cache not populated: %d", cached)
	}
}

func TestModelsDynamicFallsBackToStatic(t *testing.T) {
	// 纯动态化（产品决策）：上游失败 → 空列表（200），不再回落静态表——
	// 拉不出目录即意味着上游不可用，假名单只会让客户端选到 11102 的模型。
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 500, `boom`, false
	})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	var resp map[string]any
	json.Unmarshal(rec.Body.Bytes(), &resp)
	data := resp["data"].([]any)
	if len(data) != 0 {
		t.Errorf("pure-dynamic failure should yield empty list, got %d", len(data))
	}
}

func TestModelsFetchFailurePenalizesAccount(t *testing.T) {
	// 吸收上游 9832283：models 拉取失败只进负缓存，不 NoteError——
	// NoteError 喂的是 chat 熔断器，models 端点 5xx 跨界惩罚 chat 通道健康号。
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	p.SetBreaker(1, time.Hour, time.Hour) // 熔断阈值 1：若仍罚号，一次 fetch 失败即熔断
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 500, `boom`, false
	})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	st, _ := p.Status("u1")
	if st.Cooling {
		t.Fatalf("models fetch failure must not trip chat breaker: %+v", st)
	}
}

func TestModelsNegativeCacheOnFetchFailure(t *testing.T) {
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.lastFail = time.Time{}
	dynamicModelsCache.Unlock()

	var calls atomic.Int32 // FetchModels 企业/v3 两路并发探测回调，计数须原子
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls.Add(1)
		return 500, `boom`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})

	// 连续 3 次请求，上游持续 500 → 只应触发 1 次 fetch（负缓存生效），
	// 纯动态下空列表仍返回 200。
	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
		if rec.Code != 200 {
			t.Fatalf("req %d: code=%d body=%s", i, rec.Code, rec.Body)
		}
	}
	// 一轮探测 = 2 次上游调用（企业端点 + /v3/config 并发，两路全失败才进负缓存）。
	if got := calls.Load(); got != 2 {
		t.Errorf("want 2 probes (console + v3), got %d", got)
	}

	// 冷却期结束（把失败时间戳拨回 10 分钟前）→ 应重新 fetch。
	dynamicModelsCache.Lock()
	dynamicModelsCache.lastFail = time.Now().Add(-10 * time.Minute)
	dynamicModelsCache.Unlock()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 {
		t.Fatalf("after cooldown: code=%d", rec.Code)
	}
	if got := calls.Load(); got != 4 {
		t.Errorf("want 4 probes after cooldown (2 rounds x 2), got %d", got)
	}
}

func TestAPIKeyAuth(t *testing.T) {
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: upstream.New(),
		APIKey:   "secret",
	})
	// 无 key
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Errorf("no key: code=%d", rec.Code)
	}
	// 错 key
	req = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer wrong")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Errorf("wrong key: code=%d", rec.Code)
	}
	// 对 key（请求会继续打到上游，但此处上游 client 会失败 —— 只要不是 401 就行）
	req = httptest.NewRequest("GET", "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer secret")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Errorf("right key: code=%d", rec.Code)
	}
}

func TestStatusEndpoint(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", Nickname: "nick", AccessToken: "at", ExpiresAt: 9999999999})
	p.SetCredits("u1", 42, 0)
	h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
	req := httptest.NewRequest("GET", "/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"uid":"u1"`) || !strings.Contains(body, `"credits":42`) {
		t.Errorf("body=%s", body)
	}
	if strings.Contains(body, "AccessToken") || strings.Contains(body, `"at"`) {
		t.Error("token leaked in status output")
	}
	// Phase 3 汇总字段。
	var statusBody map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &statusBody); err != nil {
		t.Fatalf("status not json: %v", err)
	}
	if statusBody["total"] != float64(1) || statusBody["healthy"] != float64(1) ||
		statusBody["cooling"] != float64(0) || statusBody["disabled"] != float64(0) ||
		statusBody["in_flight_full"] != float64(0) {
		t.Errorf("summary=%v want total=1 healthy=1 cooling=0 disabled=0 in_flight_full=0", statusBody)
	}
	// Phase v3：池级 sticky_sessions + redis_mode。
	if statusBody["sticky_sessions"] != float64(0) {
		t.Errorf("sticky_sessions=%v want 0", statusBody["sticky_sessions"])
	}
	if statusBody["redis_mode"] != "noop" {
		t.Errorf("redis_mode=%v want noop", statusBody["redis_mode"])
	}
}

// TestStatusInFlightFull /status 透出满载计数：healthy 且占满在途的账号数。
func TestStatusInFlightFull(t *testing.T) {
	p := testPoolWith(
		&auth.Auth{UID: "full", AccessToken: "at", ExpiresAt: 9999999999},
		&auth.Auth{UID: "free", AccessToken: "at", ExpiresAt: 9999999999},
	)
	p.SetMaxInFlight(1)
	p.Acquire("full")
	defer p.Release("full")

	h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var statusBody map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &statusBody); err != nil {
		t.Fatalf("status not json: %v", err)
	}
	if statusBody["in_flight_full"] != float64(1) {
		t.Errorf("in_flight_full=%v want 1", statusBody["in_flight_full"])
	}
	if statusBody["healthy"] != float64(2) {
		t.Errorf("healthy=%v want 2 (full is still healthy by state-machine semantics)", statusBody["healthy"])
	}
}

func TestStatusPortraitFields(t *testing.T) {
	// Phase 3：/status 单账号需返回健康画像字段。
	p := testPoolWith(&auth.Auth{UID: "u1", Nickname: "nick", AccessToken: "at", ExpiresAt: 9999999999})
	p.NoteSuccess("u1")
	p.NoteSuccess("u1")
	p.NoteError("u1") // 记录 last_err + err_total（累计，不冷却）
	p.Cooldown("u1", pool.CoolSoft, time.Hour, "429 rate limit")
	h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var body struct {
		Accounts []pool.Status `json:"accounts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("status not json: %v", err)
	}
	if len(body.Accounts) != 1 {
		t.Fatalf("accounts=%d", len(body.Accounts))
	}
	st := body.Accounts[0]
	if !st.Cooling || st.CoolKind != "soft_rate" || st.CoolRemaining <= 0 {
		t.Errorf("cooling portrait=%+v", st)
	}
	if st.SuccessCount != 2 {
		t.Errorf("success_count=%d want 2", st.SuccessCount)
	}
	if st.ErrTotal != 1 {
		t.Errorf("err_total=%d want 1", st.ErrTotal)
	}
	if st.LastSuccessTime.IsZero() {
		t.Error("last_success should be set")
	}
	if st.LastErrTime.IsZero() {
		t.Error("last_err should be set")
	}
}

// TestHealthzEmptyPool 空池（healthy=0）→ 503，表示暂不可服务。
func TestHealthzEmptyPool(t *testing.T) {
	h := NewHandler(Config{Pool: pool.New(""), Upstream: upstream.New()})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("code=%d want 503 (healthy=0)", rec.Code)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("healthz not json: %v body=%s", err, rec.Body)
	}
	if resp["healthy"] != float64(0) || resp["total"] != float64(0) {
		t.Errorf("healthz json=%v", resp)
	}
}

// TestHealthz503WhenNoHealthy 所有账号禁用/冷却 → 503。
func TestHealthz503WhenNoHealthy(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999})
	p.Disable("u1", "session dead")
	h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code=%d want 503", rec.Code)
	}
	ct := rec.Header().Get("Content-Type")
	if !strings.Contains(ct, "application/json") {
		t.Errorf("ct=%q want json", ct)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("healthz not json: %v body=%s", err, rec.Body)
	}
	if resp["healthy"] != float64(0) || resp["total"] != float64(1) {
		t.Errorf("healthz json=%v want healthy=0 total=1", resp)
	}
}

// TestHealthz503WhenAllInFlightFull 全部账号 healthy 但都占满在途 → 503（与 chat 同口径），
// 且 healthy 语义未变（仍为 1）：满载不是状态机健康维度的变化，是探活口径单独叠加。
func TestHealthz503WhenAllInFlightFull(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999})
	p.SetMaxInFlight(1)
	p.Acquire("u1") // 占满唯一在途名额
	defer p.Release("u1")

	if p.ServableNow() {
		t.Fatal("servable should be false when the only healthy account is in-flight full")
	}
	h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code=%d want 503 (healthy but all in-flight full)", rec.Code)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("healthz not json: %v body=%s", err, rec.Body)
	}
	// healthy 语义未变：账号仍是 healthy（只占满在途，非冷却/禁用）。
	if resp["healthy"] != float64(1) || resp["total"] != float64(1) {
		t.Errorf("healthz json=%v want healthy=1 total=1 (healthy semantics unchanged)", resp)
	}
}

// TestHealthz200WhenHealthy 有健康账号 → 200。
func TestHealthz200WithHealthy(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d want 200", rec.Code)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("healthz not json: %v body=%s", err, rec.Body)
	}
	if resp["healthy"] != float64(1) || resp["total"] != float64(1) {
		t.Errorf("healthz json=%v want healthy=1 total=1", resp)
	}
}

// TestHealthzServiceIdentity /healthz 无论 200 还是 503 都必须带网关身份标识
// （响应体 service 字段 + X-Service 头）：宿主探测打到同端口的旧服务/其他服务时，
// 对方即使返回 2xx 也不带本标识，宿主据此判"假成功"。
func TestHealthzServiceIdentity(t *testing.T) {
	cases := []struct {
		name     string
		setup    func(*pool.Pool)
		wantCode int
	}{
		{"healthy", func(*pool.Pool) {}, http.StatusOK},
		{"unhealthy", func(p *pool.Pool) { p.Disable("u1", "session dead") }, http.StatusServiceUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999})
			tc.setup(p)
			h := NewHandler(Config{Pool: p, Upstream: upstream.New()})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
			if rec.Code != tc.wantCode {
				t.Fatalf("code=%d want %d", rec.Code, tc.wantCode)
			}
			if got := rec.Header().Get("X-Service"); got != ServiceName {
				t.Errorf("X-Service=%q want %q", got, ServiceName)
			}
			var resp map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("healthz not json: %v body=%s", err, rec.Body)
			}
			if resp["service"] != ServiceName {
				t.Errorf("service=%v want %q", resp["service"], ServiceName)
			}
		})
	}
}

// TestHealthzServiceIdentityWithoutAuth /healthz 保持无鉴权（负载均衡友好）：
// 配了 api_key 也不要求 Bearer，身份字段照常返回。
func TestHealthzServiceIdentityWithoutAuth(t *testing.T) {
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: upstream.New(),
		APIKey:   "secret",
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz must stay unauthenticated: code=%d", rec.Code)
	}
	if got := rec.Header().Get("X-Service"); got != ServiceName {
		t.Errorf("X-Service=%q want %q", got, ServiceName)
	}
}

func TestStatusRequiresAuth(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", Nickname: "nick", AccessToken: "at", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: upstream.New(), APIKey: "secret"})

	// 无 token → 401
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))
	if rec.Code != 401 {
		t.Errorf("no token: code=%d", rec.Code)
	}

	// 带 token → 200
	rec = httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/status", nil)
	req.Header.Set("Authorization", "Bearer secret")
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Errorf("with token: code=%d", rec.Code)
	}

	// /healthz 无鉴权仍 200
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 200 {
		t.Errorf("healthz: code=%d", rec.Code)
	}
}

// TestContentBlockedTriggersDegradedRetry passthrough 模式下首请求 400（11128 文案）
// → 降级重试（Degraded）→ 200，客户端无感。验证第二次出站 body 为 Degraded。
func TestContentBlockedTriggersDegradedRetry(t *testing.T) {
	// 记录每次出站请求体，断言第二次为 Degraded 文本。
	var bodies [][]byte
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			bodies = append(bodies, raw)
			// 首次（body 含原始 system）返回 400 内容拦截；后续返回 200。
			if len(bodies) == 1 {
				return &http.Response{
					StatusCode: 400,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"code":"11-128","msg":"blocked by security policy"}`)),
				}, nil
			}
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseOK)),
			}, nil
		})},
		ChatBaseCN: "https://fake.example",
	}
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up, PromptMode: "passthrough"})

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"system","content":"原始指纹"},{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s (want 200 after degraded retry)", rec.Code, rec.Body)
	}
	if len(bodies) != 2 {
		t.Fatalf("want 2 upstream calls (first 400 + retry), got %d", len(bodies))
	}
	// 第二次出站 body 的 messages 头部 system 内容应为 Degraded 文本。
	if !strings.Contains(string(bodies[1]), prompt.Degraded) {
		t.Errorf("second body should contain Degraded prompt: %s", bodies[1])
	}
	if strings.Contains(string(bodies[1]), "原始指纹") {
		t.Errorf("second body should not contain original system: %s", bodies[1])
	}
}

// TestContentBlockedStickyDegraded 降级后新请求直达 Degraded（不再先撞 400）。
func TestContentBlockedStickyDegraded(t *testing.T) {
	var firstCall bool
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if !firstCall {
			firstCall = true
			return 400, `{"code":"11-128","msg":"blocked by security policy"}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up, PromptMode: "passthrough"})

	// 首请求触发降级 → 200。
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"system","content":"x"},{"role":"user","content":"hi"}]}`)))
	if rec.Code != 200 {
		t.Fatalf("first req code=%d", rec.Code)
	}
	// 降级粘性：新请求 Active()=true，body 已被 Rewrite(Degraded)，上游首字节即 200。
	// 但 fake 上游只对 firstCall 返回 400，之后都 200，无法区分"直达"与"重试"。
	// 用 degrade.Active() 直接断言粘性生效。
	if !h.degrade.Active() {
		t.Fatal("degrade should be active after trigger")
	}
}

// TestContentBlockedCustomModeDoesNotDegrade custom 模式不触发降级重试
// （custom 已用自有提示词替换，不应再有 system 来源误报）；仍拦则直接回
// 400 content_blocked 防火墙文案（不轮转、不暴露账号/上游错误码）。
func TestContentBlockedCustomModeDoesNotDegrade(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 400, `{"code":"11-128","msg":"blocked by security policy"}`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up, PromptMode: "custom", PromptText: "SYS"})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"system","content":"old"},{"role":"user","content":"hi"}]}`)))
	// custom 模式下仍拦 → 400 content_blocked（内容终态，换号无意义），不降级重试。
	if rec.Code != 400 {
		t.Fatalf("code=%d want 400 content_blocked (custom does not degrade)", rec.Code)
	}
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal: %v (body=%s)", err, rec.Body.String())
	}
	if env.Error.Code != "content_blocked" {
		t.Errorf("error.code=%q want content_blocked", env.Error.Code)
	}
	// 错误透传（error-passthrough，吸收上游 5755fe3）：message 装上游 body 原文
	// （code/msg 原样），客户端必须看到真实错误才能排查；gateway_hint 并列补充。
	if !strings.Contains(rec.Body.String(), "11-128") {
		t.Errorf("message should carry upstream original body (passthrough): %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "gateway_hint") {
		t.Errorf("content_blocked should carry gateway_hint: %s", rec.Body.String())
	}
	if h.degrade.Active() {
		t.Error("degrade should NOT be active in custom mode")
	}
}

// TestContentBlockedDoesNotPenalizeAccount ErrContentBlocked 不罚账号（无冷却/熔断/NoteError）。
func TestContentBlockedDoesNotPenalizeAccount(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 400, `{"code":"11-128","msg":"blocked by security policy"}`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	// 熔断阈值 1：若误罚 NoteError 一次即熔断；content_blocked 不应喂熔断。
	p.SetBreaker(1, time.Hour, time.Hour)
	h := NewHandler(Config{Pool: p, Upstream: up, PromptMode: "passthrough"})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))

	st, _ := p.Status("u1")
	if st.Cooling || st.Disabled || st.ErrTotal != 0 {
		t.Fatalf("ErrContentBlocked should not penalize account: %+v", st)
	}
}

// TestCustomModeFingerprintSanitizePreserved custom 端到端：user 消息含 Claude Code
// 指纹句（PR39 fixture 串）→ Rewrite 注入自有 system → 经 sanitize → 出站 body 中
// 该指纹被改写、system 为自有提示词。证明两层（提示词替换 + 清洗）叠加工作。
//
// 两层各自职责（互不替代）：
//   - prompt.Rewrite 替换 system/developer 消息（消灭 system 来源指纹）；
//   - sanitizeMessages 改写 user/assistant 消息中残留的指纹串（兜底用户上下文）。
func TestCustomModeFingerprintSanitizePreserved(t *testing.T) {
	// 捕获出站 body（prepareBody 已强制 stream + 归一 + 清洗后）。
	var sentBody []byte
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			sentBody = raw
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseOK)),
			}, nil
		})},
		ChatBaseCN: "https://fake.example",
	}
	up.SanitizeFingerprints.Store(true) // 开启清洗层（与生产一致）
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	const customSys = "我是网关自有提示词"
	h := NewHandler(Config{Pool: p, Upstream: up, PromptMode: "custom", PromptText: customSys})

	// user 消息含 Claude Code 指纹句（PR39 的 fixture 串，逐字精确指纹）。
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{
		"model":"glm-5.2",
		"stream":true,
		"messages":[
			{"role":"system","content":"You are Claude Code, Anthropic's official CLI for Claude."},
			{"role":"user","content":"You are Claude Code, Anthropic's official CLI for Claude. Main branch (you will usually use this for PRs)"}
		]
	}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	out := string(sentBody)
	// 1) system 为自有提示词，旧 system 内容零残留。
	if !strings.Contains(out, customSys) {
		t.Errorf("out body should contain custom system prompt: %s", out)
	}
	if strings.Contains(out, "official CLI for Claude.") && strings.Contains(out, "You are Claude Code, Anthropic's") {
		// 旧 system 原文（含句点）不应以 system 角色出现；但 sanitize 把它改写为
		// "...official CLI tool for Claude."，所以原文 fingerprint 串应消失。
	}
	// 原始指纹串（逐字精确匹配）在出站 body 中应被改写：
	// "official CLI for Claude." → "official CLI tool for Claude."
	// "Main branch (" → "Default branch ("
	if strings.Contains(out, "official CLI for Claude.") {
		t.Errorf("identity fingerprint not rewritten by sanitize in user msg: %s", out)
	}
	if strings.Contains(out, "Main branch (you will usually use this for PRs)") {
		t.Errorf("branch fingerprint not rewritten by sanitize in user msg: %s", out)
	}
	// 改写后的痕迹应在（证明 sanitize 层生效，不是"全删了"）。
	if !strings.Contains(out, "official CLI tool for Claude.") {
		t.Errorf("sanitized identity rewrite missing: %s", out)
	}
	if !strings.Contains(out, "Default branch (you will usually use this for PRs)") {
		t.Errorf("sanitized branch rewrite missing: %s", out)
	}
	// 2) messages 头部恰好一条 system = 自有提示词（Rewrite 已删旧 system）。
	var obj map[string]any
	if err := json.Unmarshal(sentBody, &obj); err != nil {
		t.Fatalf("out body not json: %v %s", err, out)
	}
	msgs := obj["messages"].([]any)
	var systemCount int
	for _, m := range msgs {
		mm := m.(map[string]any)
		if mm["role"] == "system" {
			systemCount++
			if mm["content"] != customSys {
				t.Errorf("system content=%v want %q", mm["content"], customSys)
			}
		}
	}
	if systemCount != 1 {
		t.Errorf("want exactly 1 system message, got %d (all=%v)", systemCount, msgs)
	}
}

// --- 模型原生工具调用标记修复（端到端，见 upstream/dsml.go）-----------------

// markupFixture 拼一段「正文 + 原生工具调用标记」，模拟上游在没有 tools 的请求里
// 把工具调用吐成文本的形态。分隔符按码点构造，避免测试源码里出现裸全角字面量。
func markupFixture(prose, cmd string) string {
	return markupFixtureNamed(prose, "exec_command", cmd)
}

// markupFixtureNamed 同 markupFixture，但可指定工具名（用于弱判定的形态把关测试）。
func markupFixtureNamed(prose, name, cmd string) string {
	const pipe = "\uFF5C\uFF5C"
	tag := func(rest string) string { return "<" + pipe + "DSML" + pipe + " " + rest + ">" }
	ctag := func(rest string) string { return "</" + pipe + "DSML" + pipe + " " + rest + ">" }
	return prose + tag("calls") + "\n" +
		tag(`invoke name="`+name+`"`) + "\n" +
		tag(`parameter name="cmd" string="true"`) + cmd + ctag("parameter") + "\n" +
		ctag("invoke") + "\n" + ctag("calls")
}

// markupUpstreamSSE 用一段正文拼上游 SSE（role 首帧 + 正文帧 + stop 收尾帧 + [DONE]）。
func markupUpstreamSSE(content string) string {
	chunk := func(delta map[string]any, finish any) string {
		b, _ := json.Marshal(map[string]any{
			"id": "resp-1", "object": "chat.completion.chunk", "created": 1, "model": "glm-5.2",
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
		})
		return "data: " + string(b) + "\n\n"
	}
	return chunk(map[string]any{"role": "assistant"}, nil) +
		chunk(map[string]any{"content": content}, nil) +
		chunk(map[string]any{}, "stop") +
		"data: [DONE]\n\n"
}

// declaredToolsBody 是带 tools 声明的请求体（标记修复的启用前提）。
const declaredToolsBody = `"tools":[{"type":"function","function":{"name":"exec_command",` +
	`"parameters":{"type":"object","properties":{"cmd":{"type":"string"}}}}}]`

// TestChatNonStreamRepairsMarkupToolCalls 非流式：上游把工具调用吐成正文标记时，
// 网关还原成 message.tool_calls，正文不再残留标记，finish_reason 收敛为 tool_calls。
func TestChatNonStreamRepairsMarkupToolCalls(t *testing.T) {
	content := markupFixture("先读一遍控制器。\n\n", "ls -la")
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, markupUpstreamSSE(content), true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	reqBody := `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}],` + declaredToolsBody + `}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "\uFF5C") {
		t.Fatalf("响应里仍残留标记: %s", rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("resp not json: %v body=%s", err, rec.Body)
	}
	choice := resp["choices"].([]any)[0].(map[string]any)
	msg := choice["message"].(map[string]any)
	if msg["content"] != "先读一遍控制器。\n\n" {
		t.Errorf("content=%q", msg["content"])
	}
	tcs, _ := msg["tool_calls"].([]any)
	if len(tcs) != 1 {
		t.Fatalf("tool_calls=%#v want 1 个", msg["tool_calls"])
	}
	fn, _ := tcs[0].(map[string]any)["function"].(map[string]any)
	if fn == nil || fn["name"] != "exec_command" {
		t.Fatalf("function=%#v", tcs[0])
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(fn["arguments"].(string)), &args); err != nil {
		t.Fatalf("arguments 不是合法 JSON: %v", fn["arguments"])
	}
	if args["cmd"] != "ls -la" {
		t.Errorf("cmd=%v", args["cmd"])
	}
	if choice["finish_reason"] != "tool_calls" {
		t.Errorf("finish_reason=%v want tool_calls", choice["finish_reason"])
	}
}

// TestChatStreamRepairsMarkupToolCalls 流式：同样还原成 delta.tool_calls，且收尾帧
// finish_reason 为 tool_calls、排在调用帧之后。
func TestChatStreamRepairsMarkupToolCalls(t *testing.T) {
	content := markupFixture("先读一遍控制器。\n\n", "ls -la")
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, markupUpstreamSSE(content), true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	reqBody := `{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}],` + declaredToolsBody + `}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	body := rec.Body.String()
	if strings.Contains(body, "\uFF5C") {
		t.Fatalf("流式响应里仍残留标记: %s", body)
	}
	if !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("缺 [DONE] 收尾: %s", body)
	}
	var text strings.Builder
	var calls int
	frameNo, lastCallFrame, finishFrame := 0, -1, -1
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			continue
		}
		frameNo++
		var obj map[string]any
		if err := json.Unmarshal([]byte(payload), &obj); err != nil {
			t.Fatalf("帧不是合法 JSON: %q (%v)", payload, err)
		}
		chs, _ := obj["choices"].([]any)
		if len(chs) == 0 {
			continue
		}
		ch, _ := chs[0].(map[string]any)
		d, _ := ch["delta"].(map[string]any)
		if v, ok := d["content"].(string); ok {
			text.WriteString(v)
		}
		if tcs, ok := d["tool_calls"].([]any); ok && len(tcs) > 0 {
			calls += len(tcs)
			lastCallFrame = frameNo
			fn, _ := tcs[0].(map[string]any)["function"].(map[string]any)
			if fn == nil || fn["name"] != "exec_command" {
				t.Fatalf("调用帧 function=%#v", tcs[0])
			}
		}
		if v, ok := ch["finish_reason"].(string); ok && v != "" {
			finishFrame = frameNo
			if v != "tool_calls" {
				t.Errorf("finish_reason=%q want tool_calls", v)
			}
		}
	}
	if text.String() != "先读一遍控制器。\n\n" {
		t.Errorf("正文错误: %q", text.String())
	}
	if calls != 1 {
		t.Errorf("tool_call 帧数=%d want 1", calls)
	}
	if lastCallFrame < 0 || finishFrame < 0 {
		t.Fatalf("缺调用帧或收尾帧: lastCall=%d finish=%d", lastCallFrame, finishFrame)
	}
	if finishFrame < lastCallFrame {
		t.Errorf("收尾帧（第 %d 帧）必须排在调用帧（第 %d 帧）之后", finishFrame, lastCallFrame)
	}
}

// --- 弱判定（名单为空）端到端：这是实测最常见的泄漏形态 ---------------------

// TestChatRepairsMarkupWithoutDeclaredTools 请求体里**没有** tools 声明时（tools 在
// 中转环节丢失是实测常态），弱判定必须照样把正文标记还原成 tool_calls——否则修复层
// 恰好对主场景不设防。夹具用生产环境真实泄漏的正文。
func TestChatRepairsMarkupWithoutDeclaredTools(t *testing.T) {
	content := markupFixture("", "ls -la")
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, markupUpstreamSSE(content), true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "\uFF5C") {
		t.Fatalf("响应里仍残留标记: %s", rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("resp not json: %v body=%s", err, rec.Body)
	}
	choice := resp["choices"].([]any)[0].(map[string]any)
	msg := choice["message"].(map[string]any)
	tcs, _ := msg["tool_calls"].([]any)
	if len(tcs) != 1 {
		t.Fatalf("tool_calls=%#v want 1 个", msg["tool_calls"])
	}
	fn, _ := tcs[0].(map[string]any)["function"].(map[string]any)
	if fn == nil || fn["name"] != "exec_command" {
		t.Fatalf("function=%#v", tcs[0])
	}
	if choice["finish_reason"] != "tool_calls" {
		t.Errorf("finish_reason=%v want tool_calls", choice["finish_reason"])
	}
}

// TestChatMarkupRepairRejectsNonIdentifierToolName 弱判定的把关：名字不像工具名
// （模型在正文里「讨论」这段语法时的占位符）→ 原文透传，绝不改写成工具调用。
func TestChatMarkupRepairRejectsNonIdentifierToolName(t *testing.T) {
	content := markupFixtureNamed("", "<tool_name>", "ls -la")
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, markupUpstreamSSE(content), true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("resp not json: %v body=%s", err, rec.Body)
	}
	msg := resp["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if _, ok := msg["tool_calls"]; ok {
		t.Fatalf("占位符工具名不得转换: %#v", msg["tool_calls"])
	}
	if got, _ := msg["content"].(string); !strings.Contains(got, "\uFF5C") {
		t.Fatalf("应原文透传，实际 content=%q", got)
	}
}

// TestChatMarkupRepairStrictModeRejectsUndeclaredTool 名单非空时走严格判定：
// 块内工具名不在名单里 → 不转换（即使名字形态合法）。
func TestChatMarkupRepairStrictModeRejectsUndeclaredTool(t *testing.T) {
	content := markupFixtureNamed("", "rm_rf_everything", "ls -la")
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, markupUpstreamSSE(content), true
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	reqBody := `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}],` + declaredToolsBody + `}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("resp not json: %v body=%s", err, rec.Body)
	}
	msg := resp["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	if _, ok := msg["tool_calls"]; ok {
		t.Fatalf("未声明的工具名不得转换: %#v", msg["tool_calls"])
	}
}

// TestChatHiddenModelRejected models.hidden 黑名单：点名调用直接 400 拒绝，
// 不打上游、不占选号；未隐藏的模型照常放行。
func TestChatHiddenModelRejected(t *testing.T) {
	var calls int
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 200, sseOK, true
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up, ModelsHidden: []string{"glm-5.2", "global:secret-model"}})

	post := func(model string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		body := []byte(`{"model":"` + model + `","messages":[]}`)
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(body)))
		return rec
	}

	// 裸名隐藏 → 裸名 / cn: / global: 三种写法都拒绝
	for _, model := range []string{"glm-5.2", "cn:glm-5.2", "global:glm-5.2"} {
		rec := post(model)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("model %q: code=%d, want 400", model, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "model_unavailable") {
			t.Errorf("model %q: body=%s, want model_unavailable", model, rec.Body.String())
		}
	}
	// 前缀精确隐藏：只藏 global 域
	if rec := post("global:secret-model"); rec.Code != http.StatusBadRequest {
		t.Errorf("global:secret-model: code=%d, want 400", rec.Code)
	}
	if calls != 0 {
		t.Errorf("hidden models must not reach upstream: calls=%d", calls)
	}

	// cn:secret-model 不在黑名单 → 放行并打到上游
	rec := post("cn:secret-model")
	if rec.Code != http.StatusOK {
		t.Fatalf("cn:secret-model: code=%d body=%s, want 200", rec.Code, rec.Body.String())
	}
	if calls != 1 {
		t.Errorf("allowed model: upstream calls=%d, want 1", calls)
	}
}

// TestModelsHiddenFiltered models.hidden 黑名单：/v1/models 列表里过滤掉隐藏模型。
// 用包级 dynamicModelsCache 预置目录，避免联网拉取。
func TestModelsHiddenFiltered(t *testing.T) {
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = []upstream.ModelInfo{{ID: "glm-5.2"}, {ID: "deepseek-v3"}}
	dynamicModelsCache.fetched = time.Now()
	dynamicModelsCache.Unlock()
	defer func() {
		dynamicModelsCache.Lock()
		dynamicModelsCache.ids = nil
		dynamicModelsCache.fetched = time.Time{}
		dynamicModelsCache.lastFail = time.Time{}
		dynamicModelsCache.Unlock()
	}()

	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, `{"data":[]}`, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up, ModelsHidden: []string{"deepseek-v3"}})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s, want 200", rec.Code, rec.Body.String())
	}
	var resp struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode /v1/models: %v", err)
	}
	ids := map[string]bool{}
	for _, m := range resp.Data {
		ids[m.ID] = true
	}
	if !ids["cn:glm-5.2"] {
		t.Errorf("visible model missing from list: ids=%v", ids)
	}
	if ids["cn:deepseek-v3"] {
		t.Errorf("hidden model leaked into /v1/models: ids=%v", ids)
	}
}

// newRefreshFakeUpstream 构造可区分 lazy refresh 与 chat 的 fake upstream。
// refresh 回调返回 (status, body, header, err)；err 非 nil 模拟传输层失败。
func newRefreshFakeUpstream(t *testing.T, refresh func() (int, string, http.Header, error), chat func(authz string) (int, string, bool)) *upstream.Client {
	t.Helper()
	return &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/v2/plugin/auth/token/refresh") {
				status, body, hdr, err := refresh()
				if err != nil {
					return nil, err
				}
				if hdr == nil {
					hdr = http.Header{}
				}
				if hdr.Get("Content-Type") == "" {
					hdr.Set("Content-Type", "application/json")
				}
				return &http.Response{StatusCode: status, Header: hdr, Body: io.NopCloser(strings.NewReader(body))}, nil
			}
			status, body, isStream := chat(r.Header.Get("Authorization"))
			ct := "application/json"
			if isStream {
				ct = "text/event-stream"
			}
			return &http.Response{
				StatusCode: status,
				Header:     http.Header{"Content-Type": []string{ct}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		})},
		ChatBaseCN:    "https://fake.example",
		BillingBaseCN: "https://fake.example",
	}
}

// TestLazyRefreshRateLimitDoesNotFeedBreakerAndArmsGate 懒刷新遇 429（Retry-After: 120）：
// 不 NoteError/NoteFailures/不熔断，只给该号软冷却 + 打开进程级退避闸；紧接着另一个
// 同样 NeedsRefresh 但 token 尚未过期的号跳过 refresh，直接用现有 token 聊天成功。
func TestLazyRefreshRateLimitDoesNotFeedBreakerAndArmsGate(t *testing.T) {
	fastRotation(t)
	var refreshCalls, chatCalls atomic.Int32
	up := newRefreshFakeUpstream(t, func() (int, string, http.Header, error) {
		refreshCalls.Add(1)
		hdr := http.Header{}
		hdr.Set("Retry-After", "120")
		return http.StatusTooManyRequests, `{"code":11140,"msg":"rate limiting"}`, hdr, nil
	}, func(authz string) (int, string, bool) {
		chatCalls.Add(1)
		if authz != "Bearer at-r2" {
			return 500, `{"code":500,"msg":"unexpected account"}`, false
		}
		return 200, sseOK, false
	})
	exp := time.Now().Add(5 * time.Minute).Unix()
	p := testPoolWith(
		&auth.Auth{UID: "r1", AccessToken: "at-r1", RefreshToken: "rt-r1", ExpiresAt: exp},
		&auth.Auth{UID: "r2", AccessToken: "at-r2", RefreshToken: "rt-r2", ExpiresAt: exp},
	)
	h := NewHandler(Config{Pool: p, Upstream: up})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s (want 200 via r2 with existing token)", rec.Code, rec.Body)
	}
	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("refresh calls=%d want 1 (backoff gate must skip r2 refresh)", got)
	}
	if got := chatCalls.Load(); got != 1 {
		t.Fatalf("chat calls=%d want 1 (r1 must not chat after refresh failure)", got)
	}
	st1, ok := p.Status("r1")
	if !ok {
		t.Fatal("r1 missing")
	}
	if st1.Disabled {
		t.Errorf("r1 must not be disabled: %+v", st1)
	}
	if st1.ErrTotal != 0 || st1.BreakerFails != 0 || st1.ConsecutiveFails != 0 {
		t.Errorf("refresh 429 must not feed NoteError/NoteFailures: %+v", st1)
	}
	if !st1.Cooling || st1.CoolKind != "soft_rate" {
		t.Errorf("r1 should be in soft cooldown: %+v", st1)
	}
	if st1.Reason != "token refresh rate limited / retry-after" {
		t.Errorf("r1 reason=%q", st1.Reason)
	}
	if st1.CoolRemaining < 100 || st1.CoolRemaining > 121 {
		t.Errorf("r1 cool_remaining_sec=%d want ~120 (Retry-After)", st1.CoolRemaining)
	}
	gate := time.Unix(0, h.refreshBackoffUntil.Load())
	if !gate.After(time.Now()) || gate.After(time.Now().Add(3*time.Minute)) {
		t.Errorf("refresh backoff gate=%v want ~now+120s", gate)
	}
	st2, _ := p.Status("r2")
	if st2.Cooling || st2.Disabled {
		t.Errorf("r2 should remain healthy: %+v", st2)
	}
}

// TestLazyRefreshTransientFailureShortCooldownNoBreaker 懒刷新遇 500/网络错误：
// 短软冷却当前号（2m），不 NoteError/NoteFailures/不熔断，且不打开 429 退避闸。
func TestLazyRefreshTransientFailureShortCooldownNoBreaker(t *testing.T) {
	fastRotation(t)
	cases := []struct {
		name    string
		refresh func() (int, string, http.Header, error)
	}{
		{"http 500", func() (int, string, http.Header, error) {
			return http.StatusInternalServerError, `{"code":500,"msg":"internal error"}`, nil, nil
		}},
		{"network error", func() (int, string, http.Header, error) {
			return 0, "", nil, errors.New("dial tcp: connection reset by peer")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var refreshCalls, chatCalls atomic.Int32
			up := newRefreshFakeUpstream(t, func() (int, string, http.Header, error) {
				refreshCalls.Add(1)
				return tc.refresh()
			}, func(authz string) (int, string, bool) {
				chatCalls.Add(1)
				return 200, sseOK, false
			})
			p := testPoolWith(&auth.Auth{
				UID: "r1", AccessToken: "at-r1", RefreshToken: "rt-r1",
				ExpiresAt: time.Now().Add(5 * time.Minute).Unix(),
			})
			h := NewHandler(Config{Pool: p, Upstream: up})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
				strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("code=%d want 503 body=%s", rec.Code, rec.Body)
			}
			if got := refreshCalls.Load(); got != 1 {
				t.Fatalf("refresh calls=%d want 1", got)
			}
			if got := chatCalls.Load(); got != 0 {
				t.Fatalf("chat calls=%d want 0 (refresh failed, account must not be reused)", got)
			}
			st, _ := p.Status("r1")
			if st.Disabled {
				t.Errorf("r1 must not be disabled: %+v", st)
			}
			if st.ErrTotal != 0 || st.BreakerFails != 0 || st.ConsecutiveFails != 0 {
				t.Errorf("transient refresh failure must not feed breaker/failures: %+v", st)
			}
			if !st.Cooling || st.CoolKind != "soft_rate" {
				t.Errorf("r1 should be in short soft cooldown: %+v", st)
			}
			if st.Reason != "token refresh transient failure" {
				t.Errorf("r1 reason=%q", st.Reason)
			}
			if st.CoolRemaining < 110 || st.CoolRemaining > 121 {
				t.Errorf("r1 cool_remaining_sec=%d want ~120", st.CoolRemaining)
			}
			if got := h.refreshBackoffUntil.Load(); got != 0 {
				t.Errorf("refresh backoff gate must stay disarmed for non-429 error, got %v", time.Unix(0, got))
			}
		})
	}
}

// TestLazyRefreshFailurePreservesModelCooldown 懒刷新失败走 CooldownAuthOnly：
// 不擦除该号已有 6004 模型级冷却；429 Retry-After: 20 的账号级冷却被提升到
// 60s 下限（严格大于池默认 30s 全冷却兜底探测窗口）。
func TestLazyRefreshFailurePreservesModelCooldown(t *testing.T) {
	fastRotation(t)
	cases := []struct {
		name        string
		refresh     func() (int, string, http.Header, error)
		wantStatus  int
		wantMinCool int64
		wantMaxCool int64
		wantGate    bool
	}{
		{"http 500", func() (int, string, http.Header, error) {
			return http.StatusInternalServerError, `{"code":500,"msg":"internal error"}`, nil, nil
		}, http.StatusServiceUnavailable, 110, 121, false},
		{"429 retry-after 20", func() (int, string, http.Header, error) {
			hdr := http.Header{}
			hdr.Set("Retry-After", "20")
			return http.StatusTooManyRequests, `{"code":11140,"msg":"rate limiting"}`, hdr, nil
		}, http.StatusTooManyRequests, 55, 61, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var refreshCalls atomic.Int32
			up := newRefreshFakeUpstream(t, func() (int, string, http.Header, error) {
				refreshCalls.Add(1)
				return tc.refresh()
			}, func(authz string) (int, string, bool) {
				return 200, sseOK, false
			})
			p := testPoolWith(&auth.Auth{
				UID: "r1", AccessToken: "at-r1", RefreshToken: "rt-r1",
				ExpiresAt: time.Now().Add(5 * time.Minute).Unix(),
			})
			const preservedModel = "glm-5.3"
			p.CooldownSoftForModel("r1", time.Minute, time.Now().Add(50*time.Minute), preservedModel, "6004 model rate limit")
			h := NewHandler(Config{Pool: p, Upstream: up})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
				strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
			if rec.Code != tc.wantStatus {
				t.Fatalf("code=%d want %d body=%s", rec.Code, tc.wantStatus, rec.Body)
			}
			if got := refreshCalls.Load(); got != 1 {
				t.Fatalf("refresh calls=%d want 1", got)
			}
			st, _ := p.Status("r1")
			if st.Disabled {
				t.Errorf("r1 must not be disabled: %+v", st)
			}
			if !st.Cooling || st.CoolKind != "soft_rate" {
				t.Errorf("r1 should be in soft cooldown: %+v", st)
			}
			if st.CoolRemaining < tc.wantMinCool || st.CoolRemaining > tc.wantMaxCool {
				t.Errorf("r1 cool_remaining_sec=%d want [%d,%d]", st.CoolRemaining, tc.wantMinCool, tc.wantMaxCool)
			}
			// CooldownAuthOnly 不得擦除该号已有 6004 模型级冷却（仍在限额台账里）。
			found6004 := false
			for _, rm := range st.RateLimitedModels {
				if rm.Model == preservedModel && rm.Kind == "rate_limit" {
					found6004 = true
				}
			}
			if !found6004 {
				t.Fatalf("model cooldown %q was erased by lazy refresh failure: %+v", preservedModel, st.RateLimitedModels)
			}
			gateArmed := h.refreshBackoffUntil.Load() != 0
			if gateArmed != tc.wantGate {
				t.Errorf("refresh gate armed=%v want %v", gateArmed, tc.wantGate)
			}
		})
	}
}

// TestLazyRefreshGateExpiredTokenCooldownAuthOnly 退避闸内 token 已过期：不调
// RefreshToken，改用 CooldownAuthOnly 冷却 2m（>30s 探测窗口）并保留模型级冷却。
func TestLazyRefreshGateExpiredTokenCooldownAuthOnly(t *testing.T) {
	fastRotation(t)
	var refreshCalls atomic.Int32
	up := newRefreshFakeUpstream(t, func() (int, string, http.Header, error) {
		refreshCalls.Add(1)
		return 200, `{"code":0,"data":{"accessToken":"new","refreshToken":"new","expiresIn":3600}}`, nil, nil
	}, func(authz string) (int, string, bool) {
		return 200, sseOK, false
	})
	p := testPoolWith(&auth.Auth{
		UID: "r1", AccessToken: "at-r1", RefreshToken: "rt-r1",
		ExpiresAt: time.Now().Add(-time.Minute).Unix(),
	})
	const preservedModel = "glm-5.3"
	p.CooldownSoftForModel("r1", time.Minute, time.Now().Add(50*time.Minute), preservedModel, "6004 model rate limit")
	h := NewHandler(Config{Pool: p, Upstream: up})
	h.refreshBackoffUntil.Store(time.Now().Add(time.Minute).UnixNano())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code=%d want 503 body=%s", rec.Code, rec.Body)
	}
	if got := refreshCalls.Load(); got != 0 {
		t.Fatalf("refresh calls=%d want 0 (gate must block refresh for expired token)", got)
	}
	st, _ := p.Status("r1")
	if st.Disabled {
		t.Errorf("r1 must not be disabled: %+v", st)
	}
	if !st.Cooling || st.CoolKind != "soft_rate" {
		t.Errorf("r1 should be in soft cooldown: %+v", st)
	}
	if st.CoolRemaining < 110 || st.CoolRemaining > 121 {
		t.Errorf("r1 cool_remaining_sec=%d want ~120", st.CoolRemaining)
	}
	found6004 := false
	for _, rm := range st.RateLimitedModels {
		if rm.Model == preservedModel {
			found6004 = true
		}
	}
	if !found6004 {
		t.Fatalf("model cooldown %q was erased: %+v", preservedModel, st.RateLimitedModels)
	}
}

// TestRestrictionGateBackoffDoublingAndCalmReset 11140 连坐闸退避：60s 起、30m 内
// 再次触发翻倍、封顶 10m；超过 30m 平静期后重置回 60s；域之间互不影响。
func TestRestrictionGateBackoffDoublingAndCalmReset(t *testing.T) {
	var g restrictionGate
	base := time.Now()
	if g.active("cn", base) {
		t.Fatal("gate should be inactive initially")
	}
	if d := g.trigger("cn", base); d != restrictionBackoffBase {
		t.Fatalf("first trigger=%s want %s", d, restrictionBackoffBase)
	}
	if !g.active("cn", base.Add(30*time.Second)) {
		t.Fatal("cn gate should be active within backoff window")
	}
	if g.active("global", base) {
		t.Fatal("global gate must not be affected by cn trigger")
	}
	if d := g.trigger("cn", base.Add(time.Minute)); d != 2*restrictionBackoffBase {
		t.Fatalf("second trigger=%s want %s", d, 2*restrictionBackoffBase)
	}
	if d := g.trigger("cn", base.Add(2*time.Minute)); d != 4*restrictionBackoffBase {
		t.Fatalf("third trigger=%s want %s", d, 4*restrictionBackoffBase)
	}
	for i := 0; i < 5; i++ {
		g.trigger("cn", base.Add(time.Duration(3+i)*time.Minute))
	}
	if d := g.trigger("cn", base.Add(10*time.Minute)); d != restrictionBackoffMax {
		t.Fatalf("repeated trigger=%s want cap %s", d, restrictionBackoffMax)
	}
	if d := g.trigger("cn", base.Add(41*time.Minute)); d != restrictionBackoffBase {
		t.Fatalf("trigger after 30m calm window=%s want reset %s", d, restrictionBackoffBase)
	}
}

// TestRestrictionGateNoteAndCheckThresholdsAndWindow 校验 noteAndCheck 的三档阈值、
// 同 UID 不重复计数、60s 滑动窗口过期清理、触发后清空窗口计数以及触发时翻倍。
func TestRestrictionGateNoteAndCheckThresholdsAndWindow(t *testing.T) {
	base := time.Now()

	// 小池 healthyBefore<=2：第 1 个不同 UID 即触发。
	var gSmall restrictionGate
	if ok, d := gSmall.noteAndCheck("cn", "u1", base, 2); !ok || d != restrictionBackoffBase {
		t.Fatalf("healthy<=2 first uid: ok=%v d=%s want true/%s", ok, d, restrictionBackoffBase)
	}

	// 中池 healthyBefore<=4：第 2 个不同 UID 触发；同 UID 重复不重复计数；再次触发翻倍。
	var gMid restrictionGate
	if ok, _ := gMid.noteAndCheck("cn", "u1", base, 4); ok {
		t.Fatal("healthy=4: first uid must not trigger")
	}
	if ok, _ := gMid.noteAndCheck("cn", "u1", base.Add(time.Second), 4); ok {
		t.Fatal("healthy=4: same uid must not double count")
	}
	if ok, d := gMid.noteAndCheck("cn", "u2", base.Add(2*time.Second), 4); !ok || d != restrictionBackoffBase {
		t.Fatalf("healthy=4 second distinct uid: ok=%v d=%s want true/%s", ok, d, restrictionBackoffBase)
	}
	// 触发后窗口计数已清空：再来一个 UID 不应立刻再次触发。
	if ok, _ := gMid.noteAndCheck("cn", "u3", base.Add(3*time.Second), 4); ok {
		t.Fatal("hits must be cleared after trigger; single uid should not retrigger")
	}
	if ok, d := gMid.noteAndCheck("cn", "u4", base.Add(time.Minute), 4); !ok || d != 2*restrictionBackoffBase {
		t.Fatalf("second trigger within calm window: ok=%v d=%s want true/%s", ok, d, 2*restrictionBackoffBase)
	}

	// 大池 healthy=30 → threshold=3；60s 窗口外的旧命中被清除。
	var gBig restrictionGate
	if ok, _ := gBig.noteAndCheck("cn", "u1", base, 30); ok {
		t.Fatal("healthy=30: 1st uid must not trigger")
	}
	if ok, _ := gBig.noteAndCheck("cn", "u2", base.Add(30*time.Second), 30); ok {
		t.Fatal("healthy=30: 2nd uid must not trigger")
	}
	// base+61s：u1 已超 60s 窗口被清，u2 仍有 31s 有效；u3 加入后窗口内 2 个 < 3。
	if ok, _ := gBig.noteAndCheck("cn", "u3", base.Add(61*time.Second), 30); ok {
		t.Fatal("healthy=30: expired u1 must be pruned; 2 in window must not trigger")
	}
	if ok, d := gBig.noteAndCheck("cn", "u4", base.Add(62*time.Second), 30); !ok || d != restrictionBackoffBase {
		t.Fatalf("healthy=30 3rd distinct uid in window: ok=%v d=%s want true/%s", ok, d, restrictionBackoffBase)
	}
}

// TestAccountRestrictionCascadeGateStopsRotation 11140 request illegal 连坐闸：
// 10 个健康号、阈值 max(2,10/10)=2；第 2 个号命中后立即停止换号并返回 503
// account_restricted_cooldown，后续请求快速失败不再命中上游；只在 cn 域生效。
func TestAccountRestrictionCascadeGateStopsRotation(t *testing.T) {
	enableGlobalRealm(t)
	fastRotation(t)
	var chatCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		chatCalls.Add(1)
		if authz == "Bearer at-g" {
			return 200, sseOK, false
		}
		return 400, `{"code":11140,"msg":"request illegal"}`, false
	})
	auths := make([]*auth.Auth, 0, 11)
	for i := 0; i < 10; i++ {
		auths = append(auths, &auth.Auth{UID: fmt.Sprintf("u%02d", i), AccessToken: fmt.Sprintf("at%d", i), ExpiresAt: 9999999999})
	}
	auths = append(auths, &auth.Auth{UID: "g1", AccessToken: "at-g", ExpiresAt: 9999999999, Domain: "workbuddy.ai"})
	p := testPoolWith(auths...)
	h := NewHandler(Config{Pool: p, Upstream: up})
	reqBody := `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code=%d want 503 body=%s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "account_restricted_cooldown") {
		t.Errorf("body=%s want code account_restricted_cooldown", rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "触发上游账号风控连坐保护") {
		t.Errorf("body=%s want cascade-guard message", rec.Body)
	}
	if got := chatCalls.Load(); got != 2 {
		t.Fatalf("chat calls=%d want 2 (threshold = max(2, 10/10))", got)
	}
	if got := p.HealthyCountForRealm("cn"); got != 8 {
		t.Errorf("healthy cn accounts=%d want 8 (two restricted accounts disabled)", got)
	}
	if !h.restrict.active("cn", time.Now()) {
		t.Fatal("cn restriction gate should be active after threshold hit")
	}
	if h.restrict.active("global", time.Now()) {
		t.Fatal("global restriction gate must not be affected")
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec2.Code != http.StatusServiceUnavailable || !strings.Contains(rec2.Body.String(), "account_restricted_cooldown") {
		t.Fatalf("fast-fail code=%d body=%s want 503 account_restricted_cooldown", rec2.Code, rec2.Body)
	}
	if got := chatCalls.Load(); got != 2 {
		t.Fatalf("chat calls after fast-fail=%d want 2 (no upstream call)", got)
	}

	// 另一域不受 cn 连坐闸影响：显式 global: 前缀照常路由并成功。
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"global:glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
	if rec3.Code != http.StatusOK {
		t.Fatalf("global explicit prefix code=%d body=%s (must not be blocked by cn gate)", rec3.Code, rec3.Body)
	}
	if got := chatCalls.Load(); got != 3 {
		t.Fatalf("chat calls after global request=%d want 3", got)
	}
}

// TestAccountRestrictionGateAccumulatesAcrossRequests 60s 窗口内不同 UID 跨请求累计：
// 6 个健康号阈值 max(2, 6/10)=2；MaxRotate=1 让每个请求只撞 1 个 11140 号就结束，
// 第 2 个不同 UID 在窗口内累计达到 2 时触发连坐闸并返回 503。
func TestAccountRestrictionGateAccumulatesAcrossRequests(t *testing.T) {
	fastRotation(t)
	var chatCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		chatCalls.Add(1)
		return 400, `{"code":11140,"msg":"request illegal"}`, false
	})
	auths := make([]*auth.Auth, 6)
	for i := range auths {
		auths[i] = &auth.Auth{UID: fmt.Sprintf("u%02d", i), AccessToken: fmt.Sprintf("at%d", i), ExpiresAt: 9999999999}
	}
	p := testPoolWith(auths...)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 1})
	reqBody := `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`

	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec1.Code != http.StatusServiceUnavailable || strings.Contains(rec1.Body.String(), "account_restricted_cooldown") {
		t.Fatalf("first request code=%d body=%s (want generic 503, only 1 uid hit < threshold 2)", rec1.Code, rec1.Body)
	}
	if got := chatCalls.Load(); got != 1 {
		t.Fatalf("first request chat calls=%d want 1", got)
	}
	if h.restrict.active("cn", time.Now()) {
		t.Fatal("gate must not trigger after only 1 distinct uid")
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec2.Code != http.StatusServiceUnavailable || !strings.Contains(rec2.Body.String(), "account_restricted_cooldown") {
		t.Fatalf("second request code=%d body=%s (2nd distinct uid in 60s window must trigger gate)", rec2.Code, rec2.Body)
	}
	if got := chatCalls.Load(); got != 2 {
		t.Fatalf("second request chat calls=%d want 2 (first account disabled, second hit triggers)", got)
	}
	if !h.restrict.active("cn", time.Now()) {
		t.Fatal("gate should be active after 2 distinct uids accumulated across requests")
	}
}

// TestAccountRestrictionGateSmallPoolStopsAfterFirstUID 小池保护：2 个号的池
// （healthy<=2 阈值=1），第 1 个号返回 11140 request illegal 后立刻触发连坐闸
// 返回 503，第 2 个号不被调用 chat、也不被 Disable。
func TestAccountRestrictionGateSmallPoolStopsAfterFirstUID(t *testing.T) {
	fastRotation(t)
	var chatCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		chatCalls.Add(1)
		return 400, `{"code":11140,"msg":"request illegal"}`, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at-u1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at-u2", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "account_restricted_cooldown") {
		t.Fatalf("code=%d body=%s want 503 account_restricted_cooldown", rec.Code, rec.Body)
	}
	if got := chatCalls.Load(); got != 1 {
		t.Fatalf("small pool chat calls=%d want 1 (2nd account must not be tried)", got)
	}
	if !h.restrict.active("cn", time.Now()) {
		t.Fatal("cn gate should be active immediately on small pool (<=2 healthy)")
	}
	disabled := 0
	for _, st := range p.List() {
		if st.Disabled {
			disabled++
		}
	}
	if disabled != 1 {
		t.Fatalf("disabled accounts=%d want 1 (only the hit account; 2nd must stay intact)", disabled)
	}
	if got := p.HealthyCountForRealm("cn"); got != 1 {
		t.Errorf("healthy cn accounts=%d want 1", got)
	}
}

// TestAccountRestrictionGateUsesAccountRealmOnCrossDomainPick crossRealm 选中 global
// 号时 11140 必须记到 global 闸：global 仅 1 个号按小池阈值立即触发；cn 闸保持
// 未激活且 cn 号不被禁用（不被误记账/误禁用）。
func TestAccountRestrictionGateUsesAccountRealmOnCrossDomainPick(t *testing.T) {
	enableGlobalRealm(t)
	fastRotation(t)
	var cnCalls, glCalls, gl2Calls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		switch authz {
		case "Bearer at-gl":
			glCalls.Add(1)
			return 400, `{"code":11140,"msg":"request illegal"}`, false
		case "Bearer at-gl2":
			gl2Calls.Add(1)
			return 200, sseOK, false
		default:
			cnCalls.Add(1)
			return 200, sseOK, false
		}
	})
	p := testPoolWith(
		&auth.Auth{UID: "cn1", AccessToken: "at-cn", ExpiresAt: 9999999999},
		&auth.Auth{UID: "g1", AccessToken: "at-gl", ExpiresAt: 9999999999, Domain: "workbuddy.ai"},
		&auth.Auth{UID: "g2", AccessToken: "at-gl2", ExpiresAt: 9999999999, Domain: "workbuddy.ai"},
	)
	p.SetCredits("g1", 2000, 0) // 确定性先选 g1（返回 11140 触发 global 闸）
	const model = "glm-5.2"
	// cn 号对该模型不可服务（6004），global 号可服务 → crossRealm 选到 global 号。
	p.CooldownSoftForModel("cn1", time.Minute, time.Now().Add(50*time.Minute), model, "6004 model rate limit")
	p.SetCrossDomainFallback(true)
	if p.ServableForModelRealm(model, "cn") != 0 || p.ServableForModelRealm(model, "global") != 2 {
		t.Fatalf("setup servable cn=%d global=%d", p.ServableForModelRealm(model, "cn"), p.ServableForModelRealm(model, "global"))
	}
	h := NewHandler(Config{Pool: p, Upstream: up})
	reqBody := `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "account_restricted_cooldown") {
		t.Fatalf("code=%d body=%s want 503 account_restricted_cooldown", rec.Code, rec.Body)
	}
	if glCalls.Load() != 1 || gl2Calls.Load() != 0 || cnCalls.Load() != 0 {
		t.Fatalf("first request calls cn=%d g1=%d g2=%d want 0/1/0", cnCalls.Load(), glCalls.Load(), gl2Calls.Load())
	}
	if !h.restrict.active("global", time.Now()) {
		t.Fatal("global restriction gate should be active (11140 recorded on account realm)")
	}
	if h.restrict.active("cn", time.Now()) {
		t.Fatal("cn restriction gate must stay inactive (hit account was global)")
	}
	if st, ok := p.Status("cn1"); !ok || st.Disabled {
		t.Fatalf("cn1 must not be disabled: ok=%v st=%+v", ok, st)
	}
	if st, ok := p.Status("g1"); !ok || !st.Disabled {
		t.Fatalf("g1 should be disabled after 11140: ok=%v st=%+v", ok, st)
	}

	// crossRealm 绕过防护：global 闸已激活时，裸名请求（curRealm=cn）crossRealm 选中
	// 仍健康的 g2 → 选后按 acct.Realm()=global 查闸命中，释放租约并 503，不打上游、
	// 不罚 g2。
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody)))
	if rec2.Code != http.StatusServiceUnavailable || !strings.Contains(rec2.Body.String(), "account_restricted_cooldown") {
		t.Fatalf("second request code=%d body=%s want 503 account_restricted_cooldown", rec2.Code, rec2.Body)
	}
	if gl2Calls.Load() != 0 || cnCalls.Load() != 0 {
		t.Fatalf("second request calls cn=%d g2=%d want 0/0 (post-select gate must block before upstream)", cnCalls.Load(), gl2Calls.Load())
	}
	if st, ok := p.Status("g2"); !ok || st.Disabled || st.InFlight != 0 {
		t.Fatalf("g2 must remain healthy with lease released: ok=%v st=%+v", ok, st)
	}
}

// TestAccountRestrictionPostSelectGatePreservesSticky 选后查闸命中只释放租约
// （releaseHeld），不调 fail：无辜健康号的会话粘性绑定必须保留、不被 Unbind。
func TestAccountRestrictionPostSelectGatePreservesSticky(t *testing.T) {
	enableGlobalRealm(t)
	fastRotation(t)
	var chatCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		chatCalls.Add(1)
		return 200, sseOK, false
	})
	const model = "glm-5.2"
	p := testPoolWith(
		&auth.Auth{UID: "cn1", AccessToken: "at-cn", ExpiresAt: 9999999999},
		&auth.Auth{UID: "g2", AccessToken: "at-g2", ExpiresAt: 9999999999, Domain: "workbuddy.ai"},
	)
	// cn1 对该模型不可服务（6004），裸名请求靠粘性选中 global g2（crossRealm 允许跨域粘性）。
	p.CooldownSoftForModel("cn1", time.Minute, time.Now().Add(50*time.Minute), model, "6004 model rate limit")
	p.SetCrossDomainFallback(true)
	st := newBindStore()
	sess := session.New(session.Config{TTL: time.Minute, Store: st, Available: p.AvailableUIDs})
	const sessKey = "conv-sticky"
	sess.Bind(sessKey, "g2")
	h := NewHandler(Config{Pool: p, Upstream: up, Session: sess})
	// global 域连坐退避激活（不 Disable g2）。
	h.restrict.trigger("global", time.Now())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}],"metadata":{"conversation_id":"conv-sticky"}}`)))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "account_restricted_cooldown") {
		t.Fatalf("code=%d body=%s want 503 account_restricted_cooldown", rec.Code, rec.Body)
	}
	if got := chatCalls.Load(); got != 0 {
		t.Fatalf("chat calls=%d want 0 (post-select gate must block before upstream)", got)
	}
	if g2, ok := p.Status("g2"); !ok || g2.Disabled || g2.InFlight != 0 {
		t.Fatalf("g2 must stay healthy with lease released: ok=%v st=%+v", ok, g2)
	}
	if uid, ok := st.lastUID(sessKey); !ok || uid != "g2" {
		t.Fatalf("sticky binding must be preserved: uid=%s ok=%v binds=%v", uid, ok, st.LoadBinds())
	}
	if st.delCnt != 0 {
		t.Fatalf("sticky binding must not be unbound: delCnt=%d", st.delCnt)
	}
	if uid, ok := sess.LookupForModel(sessKey, model); !ok || uid != "g2" {
		t.Fatalf("session lookup after gate rejection=%s ok=%v want g2", uid, ok)
	}
}

// TestAccountFaultNotRestrictedDoesNotTriggerCascadeGate 14017 与模型级 11140 限流
// 不属于账号 11140 request illegal，不能触发连坐闸。
func TestAccountFaultNotRestrictedDoesNotTriggerCascadeGate(t *testing.T) {
	fastRotation(t)
	cases := []struct {
		name string
		body string
	}{
		{"14017 trial not activated", `{"code":14017,"msg":"The trial version is not yet activated"}`},
		{"11140 model rate-limiting", `{"code":11140,"msg":"The model provider is rate-limiting requests."}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var chatCalls atomic.Int32
			up := newFakeUpstream(t, func(authz string) (int, string, bool) {
				chatCalls.Add(1)
				return 400, tc.body, false
			})
			auths := make([]*auth.Auth, 10)
			for i := range auths {
				auths[i] = &auth.Auth{UID: fmt.Sprintf("u%02d", i), AccessToken: fmt.Sprintf("at%d", i), ExpiresAt: 9999999999}
			}
			p := testPoolWith(auths...)
			h := NewHandler(Config{Pool: p, Upstream: up})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
				strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
			if rec.Code == http.StatusServiceUnavailable && strings.Contains(rec.Body.String(), "account_restricted_cooldown") {
				t.Fatalf("non-11140-restriction must not trigger cascade gate: code=%d body=%s", rec.Code, rec.Body)
			}
			if got := chatCalls.Load(); got != 3 {
				t.Fatalf("chat calls=%d want 3 (MaxRotate; no cascade stop)", got)
			}
			if h.restrict.active("cn", time.Now()) {
				t.Fatal("cn restriction gate must remain inactive")
			}
		})
	}
}

// TestSelfHealModelBlockThrottleOnlyAfterCleared cleared==0（全 6004 空扫）不写
// 5m 节流时间戳：随后出现的真 11102 不被节流挡住；cleared>0 后才进入 5m 节流。
func TestSelfHealModelBlockThrottleOnlyAfterCleared(t *testing.T) {
	const model = "glm-5.2"
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u3", AccessToken: "at3", ExpiresAt: 9999999999},
	)
	p.CooldownSoftForModel("u1", time.Hour, time.Now().Add(time.Hour), model, "6004 model rate limit")
	p.CooldownSoftForModel("u2", time.Hour, time.Now().Add(time.Hour), model, "6004 model rate limit")
	h := NewHandler(Config{Pool: p})
	now := time.Now()
	key := "cn\x00" + model

	cleared, attempted := h.maybeSelfHealModelBlock("cn", model, nil, now)
	if cleared != 0 || !attempted {
		t.Fatalf("all-6004 first call: cleared=%d attempted=%v want 0/true", cleared, attempted)
	}
	h.selfHealMu.Lock()
	_, recorded := h.lastSelfHeal[key]
	h.selfHealMu.Unlock()
	if recorded {
		t.Fatal("cleared=0 must not record 5m throttle timestamp")
	}

	// 10s 后出现真 11102：不应被节流挡住，必须清理成功并记录节流时间戳。
	p.BlockModelBackoff("u3", model, upstream.ModelBlockReason)
	cleared, attempted = h.maybeSelfHealModelBlock("cn", model, nil, now.Add(10*time.Second))
	if cleared != 1 || !attempted {
		t.Fatalf("after plant 11102: cleared=%d attempted=%v want 1/true", cleared, attempted)
	}
	if got := p.ServableForModelRealm(model, "cn"); got != 1 {
		t.Fatalf("after self-heal servable=%d want 1 (u3 11102 cleared, u1/u2 still 6004)", got)
	}
	h.selfHealMu.Lock()
	last, ok := h.lastSelfHeal[key]
	h.selfHealMu.Unlock()
	if !ok || !last.Equal(now.Add(10*time.Second)) {
		t.Fatalf("cleared>0 must record throttle timestamp: ok=%v last=%v", ok, last)
	}

	// 真正清掉后 5m 内再次出现 11102：节流生效，不重复清理。
	p.BlockModelBackoff("u3", model, upstream.ModelBlockReason)
	cleared, attempted = h.maybeSelfHealModelBlock("cn", model, nil, now.Add(20*time.Second))
	if cleared != 0 || attempted {
		t.Fatalf("throttled call: cleared=%d attempted=%v want 0/false", cleared, attempted)
	}
	if st := p.ModelBlockedForRealm(model, "cn"); !st.Blocked || st.Count != 3 {
		t.Fatalf("throttled self-heal must leave all model-blocked: %+v", st)
	}
}

// TestSelfHealModelBlockExcludesTriedAccounts exclude（本请求 tried）内的号即使带
// 11102 也保留：清掉它既会被 tried 挡住无法重选、又消耗 5m 节流；只清不在 exclude
// 中的号，保证清掉的 11102 能立刻被本请求重选到。
func TestSelfHealModelBlockExcludesTriedAccounts(t *testing.T) {
	const model = "glm-5.2"
	p := testPoolWith(
		&auth.Auth{UID: "A", AccessToken: "atA", ExpiresAt: 9999999999},
		&auth.Auth{UID: "B", AccessToken: "atB", ExpiresAt: 9999999999},
	)
	p.BlockModelBackoff("A", model, upstream.ModelBlockReason)
	p.BlockModelBackoff("B", model, upstream.ModelBlockReason)
	h := NewHandler(Config{Pool: p})

	cleared, attempted := h.maybeSelfHealModelBlock("cn", model, map[string]bool{"A": true}, time.Now())
	if cleared != 1 || !attempted {
		t.Fatalf("cleared=%d attempted=%v want 1/true (only B must be cleared)", cleared, attempted)
	}
	// B 解封后可被选出（A 仍在 tried 中被跳过）；若 A 也被清掉则会多选到 A。
	if acct := p.PickExcludingForRealm(map[string]bool{"A": true}, model, "cn"); acct == nil || acct.UID != "B" {
		t.Fatalf("pick with A excluded should return B, got %+v", acct)
	}
	// A 仍在 exclude 中，11102 必须保留：排除 B 后选不到任何可服务号。
	if acct := p.PickExcludingForRealm(map[string]bool{"B": true}, model, "cn"); acct != nil {
		t.Fatalf("A must stay 11102-blocked, got %s", acct.UID)
	}
	view := p.ModelLockView()
	if len(view) != 1 || view[0].Locked != 1 || view[0].Servable != 1 {
		t.Fatalf("model lock view=%+v want locked=1 servable=1 (A remains locked, B cleared)", view)
	}
}

// TestModelBlockedAllAccountsTriggersThrottledSelfHeal 11102 全池无可用时的自愈：
// 清掉 11102 负缓存后重选成功，6004 冷却保留；5m 内第二次全 11102 不再重复清理。
func TestModelBlockedAllAccountsTriggersThrottledSelfHeal(t *testing.T) {
	fastRotation(t)
	var chatCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		chatCalls.Add(1)
		return 200, sseOK, false
	})
	const model = "glm-5.2"
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at-u1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at-u2", ExpiresAt: 9999999999},
	)
	p.BlockModelBackoff("u1", model, upstream.ModelBlockReason)
	p.CooldownSoftForModel("u2", time.Hour, time.Now().Add(time.Hour), model, "6004 model rate limit")
	if got := p.ServableForModelRealm(model, "cn"); got != 0 {
		t.Fatalf("setup: servable=%d want 0", got)
	}
	h := NewHandler(Config{Pool: p, Upstream: up})
	post := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
		return rec
	}

	rec := post()
	if rec.Code != http.StatusOK {
		t.Fatalf("first request code=%d body=%s (self-heal must clear 11102 and retry)", rec.Code, rec.Body)
	}
	if got := chatCalls.Load(); got != 1 {
		t.Fatalf("chat calls=%d want 1", got)
	}
	key := "cn\x00" + model
	h.selfHealMu.Lock()
	last, ok := h.lastSelfHeal[key]
	h.selfHealMu.Unlock()
	if !ok || time.Since(last) > time.Minute {
		t.Fatalf("self-heal throttle record missing/stale: ok=%v last=%v", ok, last)
	}
	if got := p.ServableForModelRealm(model, "cn"); got != 1 {
		t.Fatalf("after self-heal servable=%d want 1 (only 11102 cleared)", got)
	}
	u2, ok := p.Status("u2")
	if !ok {
		t.Fatal("u2 missing")
	}
	found6004 := false
	for _, rm := range u2.RateLimitedModels {
		if rm.Model == model && rm.Kind == "rate_limit" {
			found6004 = true
		}
	}
	if !found6004 {
		t.Fatalf("6004 model cooldown was cleared by self-heal: %+v", u2.RateLimitedModels)
	}

	// 5m 内再次全 11102：节流生效，不重复清理，直接回原 model_unavailable。
	p.BlockModelBackoff("u1", model, upstream.ModelBlockReason)
	if got := p.ServableForModelRealm(model, "cn"); got != 0 {
		t.Fatalf("re-block setup: servable=%d want 0", got)
	}
	rec2 := post()
	if rec2.Code != http.StatusBadRequest || !strings.Contains(rec2.Body.String(), "model_unavailable") {
		t.Fatalf("second request code=%d body=%s (throttle must leave model_unavailable)", rec2.Code, rec2.Body)
	}
	if got := chatCalls.Load(); got != 1 {
		t.Errorf("chat calls=%d want 1 (throttled request must not hit upstream)", got)
	}
	h.selfHealMu.Lock()
	last2 := h.lastSelfHeal[key]
	h.selfHealMu.Unlock()
	if !last2.Equal(last) {
		t.Errorf("self-heal throttle timestamp changed within 5m: %v -> %v", last, last2)
	}
	if got := p.ServableForModelRealm(model, "cn"); got != 0 {
		t.Errorf("throttled self-heal must not clear 11102: servable=%d", got)
	}
}

// TestModelBlockedSelfHeal11158FreshAndRealmIsolation 11102 自愈精修：
//   - 本请求先命中 11158 权限拒绝不抑制 11102 自愈（freshModelBlock 只认 11102）；
//   - 自愈只清指定 realm 的 11102（cn 自愈不碰 global 的 11102，也不清刚写入的 11158）；
//   - tried 保留：已被 11158 挡下的号不会因自愈被重新调用。
func TestModelBlockedSelfHeal11158FreshAndRealmIsolation(t *testing.T) {
	enableGlobalRealm(t)
	fastRotation(t)
	var aCalls, bCalls, gCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		switch authz {
		case "Bearer at-a1":
			aCalls.Add(1)
			return 400, `{"code":11158,"msg":"model [glm-5.2] is not allowed for user type [personal_free_user]"}`, false
		case "Bearer at-b1":
			bCalls.Add(1)
			return 200, sseOK, false
		default:
			gCalls.Add(1)
			return 200, sseOK, false
		}
	})
	const model = "glm-5.2"
	p := testPoolWith(
		&auth.Auth{UID: "a1", AccessToken: "at-a1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "b1", AccessToken: "at-b1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "g1", AccessToken: "at-g1", ExpiresAt: 9999999999, Domain: "workbuddy.ai"},
	)
	p.SetCredits("a1", 2000, 0)                                 // 确定性先选 a1（11158）
	p.BlockModelBackoff("b1", model, upstream.ModelBlockReason) // 陈旧 11102
	p.BlockModelBackoff("g1", model, upstream.ModelBlockReason) // 另一域陈旧 11102
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"cn:glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s want 200 after 11102 self-heal", rec.Code, rec.Body)
	}
	if aCalls.Load() != 1 || bCalls.Load() != 1 || gCalls.Load() != 0 {
		t.Fatalf("chat calls a=%d b=%d g=%d want a=1 b=1 g=0", aCalls.Load(), bCalls.Load(), gCalls.Load())
	}
	if st := p.ModelBlockedForRealm(model, "cn"); st.Blocked {
		t.Errorf("cn 11102 should be cleared by self-heal: %+v", st)
	}
	if st := p.ModelBlockedForRealm(model, "global"); !st.Blocked || st.Count != 1 {
		t.Fatalf("global 11102 must remain after cn-only self-heal: %+v", st)
	}
	// 刚写入的 11158 也保留（SelfHealModelBlocks 只清 11102）。
	a1, ok := p.Status("a1")
	if !ok {
		t.Fatal("a1 missing")
	}
	found11158 := false
	for _, rm := range a1.RateLimitedModels {
		if rm.Model == model && strings.HasPrefix(rm.Reason, "11158") {
			found11158 = true
		}
	}
	if !found11158 {
		t.Fatalf("fresh 11158 cooldown should not be cleared by 11102 self-heal: %+v", a1.RateLimitedModels)
	}
}

// TestChatPayloadTooLargeReturns413 显式配置 MaxPayloadBytes 时，入站请求体
// 超限 → 413 request_too_large，且零上游调用。
func TestChatPayloadTooLargeReturns413(t *testing.T) {
	var chatCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		chatCalls.Add(1)
		return 200, sseOK, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	const limit = 1024
	h := NewHandler(Config{Pool: p, Upstream: up, MaxPayloadBytes: limit})
	body := `{"model":"glm-5.2","messages":[],"pad":"` + strings.Repeat("a", limit+100) + `"}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("code=%d want 413 body=%s", rec.Code, rec.Body)
	}
	var got struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("response not json: %v body=%s", err, rec.Body)
	}
	if got.Error.Code != "request_too_large" {
		t.Errorf("error.code=%q want request_too_large", got.Error.Code)
	}
	if got.Error.Type != "invalid_request_error" {
		t.Errorf("error.type=%q want invalid_request_error", got.Error.Type)
	}
	wantMsg := fmt.Sprintf("request body exceeds maximum allowed size of %d bytes", limit)
	if got.Error.Message != wantMsg {
		t.Errorf("error.message=%q want %q", got.Error.Message, wantMsg)
	}
	if got := chatCalls.Load(); got != 0 {
		t.Errorf("chat calls=%d want 0 (413 must not reach upstream)", got)
	}
}

// TestChatPayloadDefaultNoGatewayLimit MaxPayloadBytes 为 0（默认）时网关不设
// 请求体上限：>1MB 的大 body 照常走到上游 fake server，不被 413 误拦。
func TestChatPayloadDefaultNoGatewayLimit(t *testing.T) {
	var chatCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		chatCalls.Add(1)
		return 200, sseOK, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up}) // MaxPayloadBytes=0：不设限
	body := `{"model":"glm-5.2","messages":[],"pad":"` + strings.Repeat("a", 2<<20) + `"}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d want 200 (default must not enforce gateway limit) body=%.200s", rec.Code, rec.Body)
	}
	if got := chatCalls.Load(); got != 1 {
		t.Errorf("chat calls=%d want 1", got)
	}
}

// TestSelfHealNotConsumedByEmptyScanAllowsRealmFallbackSelfHeal 11102 自愈名额
// 不得被 cleared==0 空扫提前消耗：请求先在 cn 因全 6004 选不出号（空扫，不写节流），
// 跨域回退到 global 后，global 健康号带请求前就存在的陈旧 11102 负缓存，仍必须在
// 同一请求内触发自愈清理并重选成功返回 200（旧实现 selfHealed 被空扫置 true →
// global 自愈被跳过，最终 400 model_unavailable）。
func TestSelfHealNotConsumedByEmptyScanAllowsRealmFallbackSelfHeal(t *testing.T) {
	enableGlobalRealm(t)
	fastRotation(t)
	calls := map[string]int{}
	up := realmFakeUpstream(t, func(authz string) (int, string, bool) {
		calls[authz]++
		return 200, sseOK, false
	})
	const model = "glm-5.2"
	p := testPoolWith(
		cnAcct("cn1", "at-cn1"),
		globalAcct("g1", "at-g1"),
	)
	// cn：健康号但全部处于 6004 模型级冷却 → 选不出号且自愈空扫（cleared=0，不写节流）。
	p.CooldownSoftForModel("cn1", time.Hour, time.Now().Add(time.Hour), model, "6004 model rate limit")
	// global：健康号但请求开始前就带陈旧 11102 负缓存 → ServableForModelRealm==0。
	p.BlockModelBackoff("g1", model, upstream.ModelBlockReason)
	if got := p.ServableForModelRealm(model, "cn"); got != 0 {
		t.Fatalf("setup cn servable=%d want 0", got)
	}
	if got := p.ServableForModelRealm(model, "global"); got != 0 {
		t.Fatalf("setup global servable=%d want 0", got)
	}
	h := NewHandler(Config{
		Pool: p, Upstream: up,
		RealmFallbackCnToGlobal: true, GlobalEnabled: true,
		SoftCooldown: time.Minute,
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"cn:glm-5.2","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s（cleared=0 空扫不得消耗自愈名额；global 陈旧 11102 应自愈并重选成功）", rec.Code, rec.Body)
	}
	if calls["Bearer at-g1"] != 1 || calls["Bearer at-cn1"] != 0 {
		t.Fatalf("upstream calls=%v want g1=1 cn1=0", calls)
	}
	if got := p.ServableForModelRealm(model, "global"); got != 1 {
		t.Errorf("global stale 11102 should be cleared by self-heal: servable=%d want 1", got)
	}
	if got := p.ServableForModelRealm(model, "cn"); got != 0 {
		t.Errorf("cn 6004 model cooldown must remain: servable=%d want 0", got)
	}
	cn1, ok := p.Status("cn1")
	if !ok {
		t.Fatal("cn1 missing")
	}
	found6004 := false
	for _, rm := range cn1.RateLimitedModels {
		if rm.Model == model && rm.Kind == "rate_limit" {
			found6004 = true
		}
	}
	if !found6004 {
		t.Fatalf("cn1 6004 model cooldown was erased: %+v", cn1.RateLimitedModels)
	}
	h.selfHealMu.Lock()
	_, cnRecorded := h.lastSelfHeal["cn\x00"+model]
	_, globalRecorded := h.lastSelfHeal["global\x00"+model]
	h.selfHealMu.Unlock()
	if cnRecorded {
		t.Errorf("cn empty scan (cleared=0) must not record self-heal throttle")
	}
	if !globalRecorded {
		t.Errorf("global self-heal (cleared>0) should record throttle timestamp")
	}
}

// TestStreamErrorFrame11140DisablesAccount 上游 200 SSE 首帧即 error 帧
// {"error":{"code":11140,"message":"request illegal"}}：errFrame 观察者拿到的是
// 完整错误 JSON 原文，handler 以此作为 applyErrorPolicy 的 body——FrameKind 识别
// ErrAccountFault、IsAccountRestricted（code+文案双条件）命中后该号被池层硬禁用。
// 流内控制流不变：帧已透传给客户端（HTTP 200），不换号重发。
func TestStreamErrorFrame11140DisablesAccount(t *testing.T) {
	const errFrame = `{"error":{"code":11140,"message":"request illegal"}}`
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 200, "data: " + errFrame + "\n\ndata: [DONE]\n\n", true
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`)))
	// 流已开：HTTP 头为 200，error 帧原样透传（现有流式行为，不换号重发）。
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d want 200 (SSE 已开流) body=%s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), `"code":11140`) {
		t.Errorf("error frame should be passed through to client: %s", rec.Body)
	}
	st, ok := p.Status("u1")
	if !ok {
		t.Fatal("u1 missing")
	}
	if !st.Disabled {
		t.Fatalf("11140 request illegal error frame must disable account: %+v", st)
	}
	if !strings.Contains(st.DisabledReason, "11140") {
		t.Errorf("disabled reason=%q should reference 11140 restriction", st.DisabledReason)
	}
}

// TestStreamNoteLatencyUsesPerAttemptStart 回归：流式成功的 NoteLatency 以「本次
// 上游尝试起点」计 TTFB，而非整个请求入口 st.start——前一个号慢失败/换号退避的
// 耗时不能算到最终成功号头上冤枉慢号。端到端 TTFB 日志口径不在此测试范围。
func TestStreamNoteLatencyUsesPerAttemptStart(t *testing.T) {
	fastRotation(t)
	var slowCalls, fastCalls atomic.Int32
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if strings.Contains(authz, "at-fast") {
			fastCalls.Add(1)
			// 保留 ~15ms 真实耗时：noteLatency 按毫秒取整，0ms 会被忽略。
			time.Sleep(15 * time.Millisecond)
			return 200, sseOK, true
		}
		slowCalls.Add(1)
		time.Sleep(200 * time.Millisecond)
		return 402, `{"code":1,"msg":"余额不足"}`, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "slow", AccessToken: "at-slow", ExpiresAt: 9999999999},
		&auth.Auth{UID: "fast", AccessToken: "at-fast", ExpiresAt: 9999999999},
	)
	p.SetCredits("slow", 2000, 0) // 确定性源 r=0 → 先选 slow
	p.SetLatencyAware(true)
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[]}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if slowCalls.Load() != 1 || fastCalls.Load() != 1 {
		t.Fatalf("calls slow=%d fast=%d want 1/1", slowCalls.Load(), fastCalls.Load())
	}
	var fastLatency, slowLatency float64
	var fastFound, slowFound bool
	for _, s := range p.List() {
		switch s.UID {
		case "fast":
			fastLatency, fastFound = s.LatencyEwmaMs, true
		case "slow":
			slowLatency, slowFound = s.LatencyEwmaMs, true
		}
	}
	if !fastFound || !slowFound {
		t.Fatalf("List() missing accounts: fast=%v slow=%v", fastFound, slowFound)
	}
	// 旧口径（st.start 整请求入口）会把 slow 的 200ms 慢失败算进 fast 的延迟，EWMA
	// 必 >200ms；正确口径只剩 fast 自身 ~15ms，阈值留足 CI 抖动余量。
	if fastLatency <= 0 || fastLatency >= 120 {
		t.Fatalf("fast LatencyEwmaMs=%.1f want (0,120) — must exclude previous slow attempt time", fastLatency)
	}
	if slowLatency != 0 {
		t.Errorf("failed slow account must not get latency sample: LatencyEwmaMs=%v", slowLatency)
	}
}
