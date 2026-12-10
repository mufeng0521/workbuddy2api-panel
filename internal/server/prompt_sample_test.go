// prompt_sample_test.go 钉住「大前缀整段未命中 → 落采样」这条链路的接线：
// 触发条件（hit==0 且达阈值）、请求体取的是入站原文、以及关闭/命中/小前缀三种不落盘场景。
package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/promptsample"
	"github.com/linguo2625469/workbuddy2api-panel/internal/reqlog"
)

// sseUsage 构造一帧带指定 usage 的流式响应（末帧 usage 是缓存统计的唯一来源）。
func sseUsage(prompt, hit, miss, completion int) string {
	usage := `{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d,"prompt_cache_hit_tokens":%d,"prompt_cache_miss_tokens":%d}`
	return "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hi\"}}]}\n\n" +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":" +
		fmt.Sprintf(usage, prompt, completion, prompt+completion, hit, miss) + "}\n\n" +
		"data: [DONE]\n\n"
}

// sampleRow 采样文件的一行（只取断言需要的字段）。
type sampleRow struct {
	RequestID    string `json:"request_id"`
	Account      string `json:"account"`
	Model        string `json:"model"`
	PromptTokens int64  `json:"prompt_tokens"`
	MissTokens   int64  `json:"miss_tokens"`
	Body         string `json:"body"`
	Stats        struct {
		Messages int `json:"messages"`
	} `json:"stats"`
}

// readSamples 读当天样本文件；不存在时返回 nil。
func readSamples(t *testing.T, dir string) []sampleRow {
	t.Helper()
	path := filepath.Join(dir, "prefix-miss-"+time.Now().Format("2006-01-02")+".jsonl")
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatalf("read samples: %v", err)
	}
	var out []sampleRow
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		var r sampleRow
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("unmarshal sample: %v (%q)", err, line)
		}
		out = append(out, r)
	}
	return out
}

// newSamplingHandler 组装带采样器的 handler（fake 上游返回给定 SSE）。
func newSamplingHandler(t *testing.T, dir string, sse string) *Handler {
	t.Helper()
	// 采样器持有文件句柄，Windows 下不关会让 TempDir 清理失败。
	sampler := promptsample.New(promptsample.Config{Enabled: true, Dir: dir, MinPromptTokens: 8000})
	t.Cleanup(sampler.Close)
	// 与本文件无关的 cacheMissSignal 是包级全局，重置以免跨用例串味刷 WARN。
	cacheMissWarn = &cacheMissSignal{everHit: map[string]bool{}, last: map[string]time.Time{}}
	up := newFakeUpstream(t, func(string) (int, string, bool) { return 200, sse, true })
	return NewHandler(Config{
		Pool:         testPoolWith(&auth.Auth{UID: "u1abcdef", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream:     up,
		RequestLog:   reqlog.New(reqlog.Config{}),
		PromptSample: sampler,
	})
}

func postChat(t *testing.T, h *Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	h.ServeHTTP(rec, req)
	return rec
}

// TestSampleBigPrefixMissOnFullMiss 整段未命中 + prompt≥阈值 → 落一条样本，
// 且 body 是客户端入站原文（不是改写后的出站体）。
func TestSampleBigPrefixMissOnFullMiss(t *testing.T) {
	dir := t.TempDir()
	h := newSamplingHandler(t, dir, sseUsage(44237, 0, 44237, 19418))
	body := `{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"请总结这段材料"}]}`
	rec := postChat(t, h, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	rows := readSamples(t, dir)
	if len(rows) != 1 {
		t.Fatalf("samples=%d want 1", len(rows))
	}
	got := rows[0]
	if got.PromptTokens != 44237 || got.MissTokens != 44237 {
		t.Fatalf("tokens = %d/%d", got.PromptTokens, got.MissTokens)
	}
	if got.Account != "u1abcdef" {
		t.Fatalf("account = %q", got.Account)
	}
	if !strings.Contains(got.Body, "请总结这段材料") {
		t.Fatalf("sample body is not the inbound body: %q", got.Body)
	}
	if got.RequestID != rec.Header().Get("X-Request-Id") {
		t.Fatalf("request_id = %q want %q", got.RequestID, rec.Header().Get("X-Request-Id"))
	}
	if got.Stats.Messages != 1 {
		t.Fatalf("stats.messages = %d", got.Stats.Messages)
	}
}

// TestSampleSkipsWhenHit 有命中就不是整段重算 → 不落盘。
func TestSampleSkipsWhenHit(t *testing.T) {
	dir := t.TempDir()
	h := newSamplingHandler(t, dir, sseUsage(44237, 44000, 237, 100))
	postChat(t, h, `{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"x"}]}`)
	if rows := readSamples(t, dir); len(rows) != 0 {
		t.Fatalf("sampled despite cache hit: %+v", rows)
	}
}

// TestSampleSkipsSmallPrompt 未达阈值的小前缀不采（采样只服务「大前缀压缩」评估）。
func TestSampleSkipsSmallPrompt(t *testing.T) {
	dir := t.TempDir()
	h := newSamplingHandler(t, dir, sseUsage(5000, 0, 5000, 10))
	postChat(t, h, `{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"x"}]}`)
	if rows := readSamples(t, dir); len(rows) != 0 {
		t.Fatalf("sampled small prompt: %+v", rows)
	}
}

// TestSampleDisabledByDefault 不给采样器（nil）时行为与引入前完全一致：请求成功、不落盘。
func TestSampleDisabledByDefault(t *testing.T) {
	dir := t.TempDir()
	up := newFakeUpstream(t, func(string) (int, string, bool) { return 200, sseUsage(44237, 0, 44237, 1), true })
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	rec := postChat(t, h, `{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"x"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d", rec.Code)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("unexpected files: %v", entries)
	}
}
