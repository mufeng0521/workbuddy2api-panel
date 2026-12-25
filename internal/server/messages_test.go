package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/upstream"
)

// newSearchUpstream 构造指向 httptest 假上游的 upstream.Client（CN 域）。
func newSearchUpstream(t *testing.T, h http.HandlerFunc) *upstream.Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
}

// searchOKBody 上游成功响应（扁平结构，非信封）。
const searchOKBody = `{"query":"golang","type":"text2text","provider":"0",
	"results":[{"title":"Go 官网","url":"https://go.dev","snippet":"摘要"}],
	"total_results":1,"response_time_ms":120}`

// messagesBody 构造一个声明了 web_search 的 Anthropic Messages 请求。
func messagesBody(text string, declareSearch bool) string {
	tools := `[{"type":"web_search_20250305","name":"web_search","max_uses":5}]`
	if !declareSearch {
		tools = `[]`
	}
	return `{"model":"deepseek-v4-flash","max_tokens":4096,` +
		`"tools":` + tools + `,` +
		`"messages":[{"role":"user","content":[{"type":"text","text":` + quoteJSON(text) + `}]}]}`
}

func quoteJSON(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func doMessages(t *testing.T, h *Handler, apiKey, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/search/messages", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestMessagesSearchSuccess 断言成功响应符合 DSH 内置 provider 的解析契约：
// 必须有 web_search_tool_result block，其 content[] 为 web_search_result，
// 摘要走 text block 的 citations[]。
func TestMessagesSearchSuccess(t *testing.T) {
	var upstreamQuery string
	up := newSearchUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		raw := new(bytes.Buffer)
		_, _ = raw.ReadFrom(r.Body)
		_ = json.Unmarshal(raw.Bytes(), &body)
		if q, ok := body["query"].(string); ok {
			upstreamQuery = q
		}
		_, _ = w.Write([]byte(`{"query":"golang","type":"text2text","provider":"0",
			"results":[
				{"title":"Go 官网","url":"https://go.dev","snippet":"摘要一"},
				{"title":"","url":"https://example.com/x","snippet":""}
			],"total_results":2,"response_time_ms":100}`))
	})
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up})

	rec := doMessages(t, h, "", messagesBody("Perform a web search for the query: golang", true))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	// 前缀必须被剥掉，只搜 "golang"。
	if upstreamQuery != "golang" {
		t.Errorf("upstream query=%q want golang（前缀须剥离）", upstreamQuery)
	}

	var out struct {
		Type    string `json:"type"`
		Role    string `json:"role"`
		Model   string `json:"model"`
		Content []struct {
			Type      string `json:"type"`
			ToolUseID string `json:"tool_use_id"`
			Content   []struct {
				Type  string `json:"type"`
				URL   string `json:"url"`
				Title string `json:"title"`
			} `json:"content"`
			Citations []struct {
				Type      string `json:"type"`
				URL       string `json:"url"`
				CitedText string `json:"cited_text"`
			} `json:"citations"`
		} `json:"content"`
		StopReason string `json:"stop_reason"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("response must be JSON: %v", err)
	}
	if out.Type != "message" || out.Role != "assistant" || out.StopReason != "end_turn" {
		t.Errorf("envelope=%+v", out)
	}
	if out.Model != "deepseek-v4-flash" {
		t.Errorf("model=%q want 请求里的 model", out.Model)
	}
	if len(out.Content) < 2 {
		t.Fatalf("content blocks=%d want >=2（结果块 + citations 文本块）", len(out.Content))
	}
	res := out.Content[0]
	if res.Type != "web_search_tool_result" {
		t.Errorf("content[0].type=%q want web_search_tool_result", res.Type)
	}
	if res.ToolUseID == "" {
		t.Error("tool_use_id must be non-empty")
	}
	if len(res.Content) != 2 {
		t.Fatalf("results=%d want 2", len(res.Content))
	}
	if res.Content[0].URL != "https://go.dev" || res.Content[0].Title != "Go 官网" {
		t.Errorf("results[0]=%+v", res.Content[0])
	}
	// 无标题时用 URL 兜底（客户端按 title ?? hostname 渲染）。
	if res.Content[1].Title != "https://example.com/x" {
		t.Errorf("空标题兜底=%q want URL", res.Content[1].Title)
	}
	// 摘要只能走 citations。
	text := out.Content[1]
	if text.Type != "text" {
		t.Fatalf("content[1].type=%q want text", text.Type)
	}
	if len(text.Citations) != 1 || text.Citations[0].CitedText != "摘要一" || text.Citations[0].URL != "https://go.dev" {
		t.Errorf("citations=%+v", text.Citations)
	}
}

// TestMessagesSearchStringContent 断言 content 为纯字符串形态也能提取 query。
func TestMessagesSearchStringContent(t *testing.T) {
	var upstreamQuery string
	up := newSearchUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		raw := new(bytes.Buffer)
		_, _ = raw.ReadFrom(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw.Bytes(), &body)
		upstreamQuery, _ = body["query"].(string)
		_, _ = w.Write([]byte(`{"query":"x","results":[{"title":"t","url":"https://a.com"}],"total_results":1}`))
	})
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up})

	body := `{"model":"m","tools":[{"type":"web_search_20250305"}],
		"messages":[{"role":"user","content":"Perform a web search for the query: 中文查询"}]}`
	if rec := doMessages(t, h, "", body); rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if upstreamQuery != "中文查询" {
		t.Errorf("upstream query=%q want 中文查询", upstreamQuery)
	}
}

// TestMessagesSearchRejectsNonSearch 断言未声明 web_search 的请求被明确拒绝
// （而不是把用户消息当搜索词静默执行）。
func TestMessagesSearchRejectsNonSearch(t *testing.T) {
	called := false
	up := newSearchUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
		_, _ = w.Write([]byte(`{}`))
	})
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up})

	rec := doMessages(t, h, "", messagesBody("今天天气如何", false))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code=%d want 400", rec.Code)
	}
	var out struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("error body must be JSON: %v", err)
	}
	if out.Type != "error" || out.Error.Type != "invalid_request_error" {
		t.Errorf("error envelope=%+v", out)
	}
	if called {
		t.Error("未声明搜索工具时不应打上游")
	}
}

// TestMessagesSearchValidation 断言空 query / 非 JSON 被拒。
func TestMessagesSearchValidation(t *testing.T) {
	called := false
	up := newSearchUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
		_, _ = w.Write([]byte(`{}`))
	})
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up})

	cases := []struct{ name, body string }{
		{"非 JSON", `not json`},
		{"query 为空", messagesBody("", true)},
		{"query 仅前缀", messagesBody("Perform a web search for the query:", true)},
		{"query 过短", messagesBody("Perform a web search for the query: a", true)},
	}
	for _, tc := range cases {
		rec := doMessages(t, h, "", tc.body)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: code=%d want 400 body=%s", tc.name, rec.Code, rec.Body)
		}
	}
	if called {
		t.Error("校验失败不应打上游")
	}
}

// TestMessagesSearchRequiresAuth 断言鉴权与 /v1/search 同口径。
func TestMessagesSearchRequiresAuth(t *testing.T) {
	up := newSearchUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("鉴权失败不得打上游")
	})
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up, APIKey: "secret"})

	if rec := doMessages(t, h, "", messagesBody("Perform a web search for the query: x", true)); rec.Code != http.StatusUnauthorized {
		t.Fatalf("无鉴权 code=%d want 401", rec.Code)
	}
}

// TestMessagesSearchUpstreamErrorShape 断言上游错误按 Anthropic 错误形态返回。
func TestMessagesSearchUpstreamErrorShape(t *testing.T) {
	up := newSearchUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"code":429,"msg":"rate limit exceeded, will reset in 60s"}`))
	})
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up})

	rec := doMessages(t, h, "", messagesBody("Perform a web search for the query: golang", true))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("code=%d want 429", rec.Code)
	}
	var out struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("error body must be JSON: %v", err)
	}
	if out.Type != "error" || out.Error.Type != "rate_limit_error" {
		t.Errorf("error envelope=%+v want rate_limit_error", out)
	}
	if !strings.Contains(out.Error.Message, "rate limit") {
		t.Errorf("message=%q want 含上游原文", out.Error.Message)
	}
}

// TestMessagesRouteDoesNotShadowV1Messages 断言搜索端点没有占用 /v1/messages
// （该路径保留给 Anthropic 模型对话）。
func TestMessagesRouteDoesNotShadowV1Messages(t *testing.T) {
	up := newSearchUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("不得打上游")
	})
	h := NewHandler(Config{Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up})

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader([]byte(`{}`)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Errorf("POST /v1/messages code=%d want 404（该路径留给模型对话）", rec.Code)
	}
}

// TestMessagesQueryIgnoresHistory 回归：只取最后一条带文本的消息。
//
// 拼接整段历史会让客户端带多轮上下文时把历史问句一起当搜索词送上游，
// 且固定前缀因不在开头而剥不掉（最终搜一段垃圾）。
func TestMessagesQueryIgnoresHistory(t *testing.T) {
	items := []messagesTurnItem{
		{Content: json.RawMessage(`[{"type":"text","text":"帮我查下 Go 版本"}]`)},
		{Content: json.RawMessage(`[{"type":"text","text":"Perform a web search for the query: golang"}]`)},
	}
	if got := extractMessagesQuery(items); got != "golang" {
		t.Errorf("query=%q want golang（历史不得混入）", got)
	}

	// 反向：历史在前、最新一条是纯字符串形态时也要取到最后一条。
	items2 := []messagesTurnItem{
		{Content: json.RawMessage(`[{"type":"text","text":"Perform a web search for the query: old"}]`)},
		{Content: json.RawMessage(`"Perform a web search for the query: newest"`)}, // content 为纯字符串形态（JSON 字符串字面量）
	}
	if got := extractMessagesQuery(items2); got != "newest" {
		t.Errorf("query=%q want newest", got)
	}
}

// TestMessagesResponseIDsAreUnique 回归：msg id 与 tool_use_id 必须逐次唯一。
//
// 用 query 哈希会让同一 query 的重复搜索返回同一个 id——违反 Anthropic 协议里
// 「id 标识一次工具调用」的语义，下游按 id 缓存/去重会互相覆盖。
func TestMessagesResponseIDsAreUnique(t *testing.T) {
	mk := func(query string) messagesResponse {
		return buildMessagesSearchResponse(query, "m", &upstream.SearchOutcome{
			Query:   query,
			Results: []upstream.SearchResult{{Title: "t", URL: "https://a.com", Snippet: "s"}},
		})
	}
	a, b := mk("golang"), mk("golang")
	if a.ID != "" && a.ID == b.ID {
		t.Errorf("msg id 重复: %q（同 query 两次调用必须不同）", a.ID)
	}
	idOf := func(r messagesResponse) string {
		if blk, ok := r.Content[0].(messagesToolResultBlock); ok {
			return blk.ToolUseID
		}
		return ""
	}
	if x, y := idOf(a), idOf(b); x != "" && x == y {
		t.Errorf("tool_use_id 重复: %q", x)
	}
	if !strings.HasPrefix(a.ID, "msg_wb2api_") {
		t.Errorf("msg id=%q want msg_wb2api_ 前缀", a.ID)
	}
}

// TestMessagesSearchLazyRefreshRateLimitAlignedWithChat 搜索懒刷新遇 429 与 chat
// 同口径：不调 applyErrorPolicy/NoteFailures/NoteError、不禁用该号；只 CooldownAuthOnly
// 短冷却当前号并打开进程级 refresh 退避闸；同池下一个 token 未过期的号跳过
// RefreshToken（不打 refresh HTTP）直接用现有 token 完成搜索。
func TestMessagesSearchLazyRefreshRateLimitAlignedWithChat(t *testing.T) {
	fastRotation(t)
	var refreshCalls, searchCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/plugin/auth/token/refresh":
			refreshCalls.Add(1)
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":11140,"msg":"rate limiting"}`))
		case "/agenttool/v1/search":
			searchCalls.Add(1)
			if r.Header.Get("Authorization") != "Bearer at-r2" {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"code":500,"msg":"unexpected account"}`))
				return
			}
			_, _ = w.Write([]byte(searchOKBody))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	// 即将过期（默认 RefreshSkew=10m）但尚未过期：需要走懒刷新分支，但退避闸内
	// 第二个号仍可用现有 token 直接搜索。
	exp := time.Now().Add(5 * time.Minute).Unix()
	p := testPoolWith(
		&auth.Auth{UID: "r1", AccessToken: "at-r1", RefreshToken: "rt-r1", ExpiresAt: exp},
		&auth.Auth{UID: "r2", AccessToken: "at-r2", RefreshToken: "rt-r2", ExpiresAt: exp},
	)
	p.SetCredits("r1", 2000, 0) // 确定性先选 r1
	h := NewHandler(Config{Pool: p, Upstream: up})

	rec := doMessages(t, h, "", messagesBody("Perform a web search for the query: golang", true))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s (r2 应以现有 token 完成搜索)", rec.Code, rec.Body)
	}
	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("refresh calls=%d want 1 (退避闸内 r2 不得再打 refresh)", got)
	}
	if got := searchCalls.Load(); got != 1 {
		t.Fatalf("search calls=%d want 1 (r2 应完成搜索)", got)
	}
	st1, ok := p.Status("r1")
	if !ok {
		t.Fatal("r1 missing")
	}
	if st1.Disabled {
		t.Errorf("r1 must not be disabled on refresh 429: %+v", st1)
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
	if st1.CoolRemaining < 110 || st1.CoolRemaining > 121 {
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

// TestMessagesSearchLazyRefreshSessionDeadReturns503 搜索懒刷新遇 12153：
// 该号照常 Disable（与 chat 文案一致），对外回 503（不得把上游账号 token 失效的
// 401 透传成调用方 API key 错误），且不调用搜索端点。
func TestMessagesSearchLazyRefreshSessionDeadReturns503(t *testing.T) {
	fastRotation(t)
	var refreshCalls, searchCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/plugin/auth/token/refresh":
			refreshCalls.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":12153,"msg":"Offline user session not found"}`))
		case "/agenttool/v1/search":
			searchCalls.Add(1)
			_, _ = w.Write([]byte(searchOKBody))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	p := testPoolWith(&auth.Auth{
		UID: "r1", AccessToken: "at-r1", RefreshToken: "rt-r1",
		ExpiresAt: time.Now().Add(5 * time.Minute).Unix(),
	})
	h := NewHandler(Config{Pool: p, Upstream: up})

	rec := doMessages(t, h, "", messagesBody("Perform a web search for the query: golang", true))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code=%d want 503 (12153 的上游 401 不得透传给客户端) body=%s", rec.Code, rec.Body)
	}
	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("refresh calls=%d want 1", got)
	}
	if got := searchCalls.Load(); got != 0 {
		t.Fatalf("search calls=%d want 0 (refresh 失败不得继续搜索)", got)
	}
	st, ok := p.Status("r1")
	if !ok {
		t.Fatal("r1 missing")
	}
	if !st.Disabled || st.DisabledReason != "refresh session dead" {
		t.Errorf("12153 refresh must disable r1 with aligned reason: %+v", st)
	}
}

// TestMessagesSearchRefreshFailureHidesUpstreamAccountError 搜索懒刷新遇到
// 401 + 14017（trial not activated，ErrAccountFault）：对外固定 503 + 简洁可重试
// 文案，不透传 refresh 端点的账号级原文（14017/trial not activated），也不按该
// ErrKind 生成误导性 hint（问题在网关 refresh 暂不可用，不是调用方账号被限制）。
func TestMessagesSearchRefreshFailureHidesUpstreamAccountError(t *testing.T) {
	fastRotation(t)
	var refreshCalls, searchCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/plugin/auth/token/refresh":
			refreshCalls.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":14017,"msg":"trial not activated"}`))
		case "/agenttool/v1/search":
			searchCalls.Add(1)
			_, _ = w.Write([]byte(searchOKBody))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	up := &upstream.Client{HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL}
	p := testPoolWith(&auth.Auth{
		UID: "r1", AccessToken: "at-r1", RefreshToken: "rt-r1",
		ExpiresAt: time.Now().Add(5 * time.Minute).Unix(),
	})
	h := NewHandler(Config{Pool: p, Upstream: up})

	rec := doMessages(t, h, "", messagesBody("Perform a web search for the query: golang", true))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code=%d want 503 body=%s", rec.Code, rec.Body)
	}
	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("refresh calls=%d want 1", got)
	}
	if got := searchCalls.Load(); got != 0 {
		t.Fatalf("search calls=%d want 0 (refresh 失败不得继续搜索)", got)
	}
	body := rec.Body.String()
	for _, leak := range []string{"trial not activated", "14017", "account-level fault", "request channel", "session expired"} {
		if strings.Contains(body, leak) {
			t.Errorf("body leaked %q: %s", leak, body)
		}
	}
	var out struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("error body must be JSON: %v", err)
	}
	if out.Type != "error" || out.Error.Type != "api_error" {
		t.Errorf("error envelope=%+v want api_error (503 must not map to rate_limit_error)", out)
	}
	if !strings.Contains(out.Error.Message, "token refresh") || !strings.Contains(out.Error.Message, "retry") {
		t.Errorf("message=%q want concise refresh-unavailable retry wording", out.Error.Message)
	}
}
