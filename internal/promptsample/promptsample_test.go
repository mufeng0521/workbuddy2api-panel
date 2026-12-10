// promptsample_test.go 采样器的判据/截断/统计/上限/清理。
package promptsample

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestNewNormalizesDefaults 缺省/非法数值就地归一，且不因配置粗糙而失败。
func TestNewNormalizesDefaults(t *testing.T) {
	s := New(Config{})
	if s.cfg.MinPromptTokens != defaultMinPromptTokens ||
		s.cfg.MaxBytes != defaultMaxBytes ||
		s.cfg.MaxPerDay != defaultMaxPerDay ||
		s.cfg.RetentionDays != defaultRetentionDays {
		t.Fatalf("defaults not normalized: %+v", s.cfg)
	}
	// 未启用（Dir 为空）→ 一切 no-op。
	if s.Enabled() {
		t.Fatal("empty dir must be disabled")
	}
	if s.Wants(100000, 0) {
		t.Fatal("disabled sampler must not want")
	}
	s.Record(Record{Body: []byte("x")}) // 不应 panic / 不落盘
}

// TestWants 只认「整段未命中 + 达阈值」。
func TestWants(t *testing.T) {
	s := New(Config{Enabled: true, Dir: t.TempDir(), MinPromptTokens: 8000})
	cases := []struct {
		prompt, hit int64
		want        bool
	}{
		{8000, 0, true},
		{7999, 0, false},
		{44237, 1, false}, // 有命中就不是整段重算
		{44237, 0, true},
	}
	for _, c := range cases {
		if got := s.Wants(c.prompt, c.hit); got != c.want {
			t.Fatalf("Wants(%d,%d)=%v want %v", c.prompt, c.hit, got, c.want)
		}
	}
}

// TestRecordWritesAndTruncates 落盘字段齐全、超长 body 按 rune 边界截断。
func TestRecordWritesAndTruncates(t *testing.T) {
	dir := t.TempDir()
	s := New(Config{Enabled: true, Dir: dir, MaxBytes: 64, MaxPerDay: 10})
	defer s.Close()

	body := []byte(`{"messages":[{"role":"system","content":"你是助手，当前时间 2026-12-07 13:26:02"},{"role":"user","content":"` + strings.Repeat("中", 100) + `"}]}`)
	s.Record(Record{
		Time: time.Date(2026, 12, 7, 13, 26, 2, 0, time.Local), RequestID: "req-x", Account: "eab8102b",
		Model: "cn:deepseek-v4.1-flash", Conversation: "sess0001", Stream: true,
		PromptTokens: 44237, MissTokens: 44237, CompletionTokens: 19418, Credit: 4.21,
		Duration: 58 * time.Second, Body: body,
	})

	path := filepath.Join(dir, filePrefix+"2026-12-07.jsonl")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read sample: %v", err)
	}
	var got row
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(raw))), &got); err != nil {
		t.Fatalf("unmarshal sample: %v", err)
	}
	if got.RequestID != "req-x" || got.Account != "eab8102b" || got.PromptTokens != 44237 || got.MissTokens != 44237 {
		t.Fatalf("meta mismatch: %+v", got)
	}
	if got.BodyBytes != len(body) {
		t.Fatalf("body_bytes=%d want %d", got.BodyBytes, len(body))
	}
	if !got.BodyTruncated || len(got.Body) > 64 {
		t.Fatalf("body not truncated: truncated=%v len=%d", got.BodyTruncated, len(got.Body))
	}
	if !strings.HasPrefix(got.Body, `{"messages":[{"role":"system"`) {
		t.Fatalf("truncated body prefix wrong: %q", got.Body[:min(40, len(got.Body))])
	}
	if got.Stats.Messages != 2 || got.Stats.Roles["system"] != 1 || got.Stats.Roles["user"] != 1 {
		t.Fatalf("stats mismatch: %+v", got.Stats)
	}
	if !got.Stats.DynamicHead {
		t.Fatal("timestamp in system head must be detected as dynamic")
	}
	if got.Stats.SystemBytes == 0 || got.Stats.HeadPreview == "" {
		t.Fatalf("system stats missing: %+v", got.Stats)
	}
	if got.DurationMS != 58000 {
		t.Fatalf("duration_ms=%d", got.DurationMS)
	}
}

// TestStatsDuplicateAndTools 重复文本块计入 DuplicateBytes，tools 计入声明统计。
func TestStatsDuplicateAndTools(t *testing.T) {
	dup := strings.Repeat("同一段工具说明。", 20)
	body := []byte(`{"messages":[{"role":"user","content":"` + dup + `"},{"role":"user","content":"` + dup + `"}],"tools":[{"type":"function","function":{"name":"a"}},{"type":"function","function":{"name":"a"}}]}`)
	st := computeStats(body)
	if st.DuplicateBytes < len(dup) {
		t.Fatalf("duplicate bytes=%d want >=%d", st.DuplicateBytes, len(dup))
	}
	if st.ToolDefs != 2 || st.ToolDefsBytes == 0 {
		t.Fatalf("tool stats mismatch: %+v", st)
	}
	if st.DynamicHead {
		t.Fatal("no dynamic marker here")
	}
	if st.ContentBytes < len(dup) {
		t.Fatalf("content bytes=%d", st.ContentBytes)
	}
}

// TestMaxPerDay 每日上限生效（同一天只写 MaxPerDay 条）。
func TestMaxPerDay(t *testing.T) {
	dir := t.TempDir()
	s := New(Config{Enabled: true, Dir: dir, MaxPerDay: 2})
	defer s.Close()
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.Local)
	for i := 0; i < 5; i++ {
		s.Record(Record{Time: now, Body: []byte(`{"messages":[]}`)})
	}
	raw, err := os.ReadFile(filepath.Join(dir, filePrefix+"2026-12-07.jsonl"))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if n := strings.Count(strings.TrimSpace(string(raw)), "\n") + 1; n != 2 {
		t.Fatalf("lines=%d want 2", n)
	}
}

// TestPruneOldFiles 超期样本在构造时清掉，当天文件保留。
func TestPruneOldFiles(t *testing.T) {
	dir := t.TempDir()
	old := filepath.Join(dir, filePrefix+"2026-01-01.jsonl")
	if err := os.WriteFile(old, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	past := time.Now().AddDate(0, 0, -10)
	if err := os.Chtimes(old, past, past); err != nil {
		t.Fatal(err)
	}
	s := New(Config{Enabled: true, Dir: dir, RetentionDays: 3})
	defer s.Close()
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("old sample not pruned: %v", err)
	}
	// 当天新样本不受影响。
	s.Record(Record{Time: time.Now(), Body: []byte(`{"messages":[]}`)})
	if _, err := os.Stat(filepath.Join(dir, filePrefix+time.Now().Format("2006-01-02")+".jsonl")); err != nil {
		t.Fatalf("today sample missing: %v", err)
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
