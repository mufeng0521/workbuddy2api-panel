// promptsample.go 大前缀未命中采样：为「要不要压缩大前缀」提供离线样本。
//
// 为什么需要它：cache miss 告警只说「这单整段重算」，但要决定值不值得压缩，
// 必须先答三个问题——
//  1. 大前缀里到底有多少重复/冗余字节（压缩率的理论上限）；
//  2. 开头是否带每次变化的动态段（时间戳/UUID/日期）——那会让前缀永远无法复用，
//     修法是「稳定化」而不是「压缩」；
//  3. 同一客户端会不会重复上送同一前缀（一次性冷请求压了只省压缩率，会重复的
//     压不稳反而把命中率打崩）。
//
// 网关此前不落任何请求体，这三个问题都答不了，所以本包只做一件事：在
// 「整段未命中（hit==0）且 prompt ≥ 阈值」时落一条 JSONL 样本。
//
// 边界与安全：
//   - 默认关闭（enabled=false）。样本含客户端原始请求体，只应在本机排障时短期开启；
//   - 采样只读、只写本地文件，不参与任何转发决策、不改写出站 body，因此**不影响**
//     上游前缀缓存（与 cache_key 注入完全解耦）；
//   - 每日条数上限 + 保留天数，文件 0600、目录 0700。
package promptsample

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// 默认值；配置里 <=0 时由 New 归一（与 cmd/server 的 normalize 口径一致，
// 但本包自带兜底，避免裸用时除零/无上限）。
const (
	defaultMinPromptTokens = 8000
	defaultMaxBytes        = 32 << 10
	defaultMaxPerDay       = 200
	defaultRetentionDays   = 3
	filePrefix             = "prefix-miss-"
	errLogEvery            = 5 * time.Minute
)

// Config 采样配置（来自 config.prompt_sample）。
type Config struct {
	// Enabled 总开关；缺省 false。
	Enabled bool
	// Dir 样本落盘目录；空 = 不采样（即使 Enabled）。
	Dir string
	// MinPromptTokens 触发阈值（prompt_tokens）；缺省 8000。
	MinPromptTokens int
	// MaxBytes 单条样本保留的请求体字节数（截断，按 rune 边界回退）；缺省 32KiB。
	MaxBytes int
	// MaxPerDay 每日样本条数上限（进程内计数，重启归零）；缺省 200。
	MaxPerDay int
	// RetentionDays 样本保留天数；缺省 3。
	RetentionDays int
}

// Stats 请求体的结构统计——决定「压不压、怎么压」的全部依据都在这几个数里。
type Stats struct {
	// Messages 消息条数（含 system/developer）。
	Messages int `json:"messages"`
	// Roles 各 role 的消息数，便于看 system/历史/工具结果各占多少。
	Roles map[string]int `json:"roles,omitempty"`
	// SystemBytes system/developer 文本字节数（系统提示词占比）。
	SystemBytes int `json:"system_bytes"`
	// ToolDefs / ToolDefsBytes tools 声明的个数与序列化字节数。
	ToolDefs      int `json:"tool_defs"`
	ToolDefsBytes int `json:"tool_defs_bytes"`
	// ContentBytes 所有消息正文（文本块）字节数合计。
	ContentBytes int `json:"content_bytes"`
	// DuplicateBytes 重复文本块（内容完全相同的第二份及以后）的字节数合计：
	// 这是**无损规则压缩**能省下的部分，直接对应压缩率上限。
	DuplicateBytes int `json:"duplicate_bytes"`
	// DynamicHead 系统提示词前 2KiB 是否出现时间戳/UUID/日期一类每次变化的内容。
	// true 意味着「压缩」收益有限，优先做「前缀稳定化」。
	DynamicHead bool `json:"dynamic_head"`
	// HeadPreview 系统提示词前 240 字符（供人工一眼确认动态段长什么样）。
	HeadPreview string `json:"head_preview,omitempty"`
}

// Record 一条采样（调用方填充；Body 为原始入站请求体，由本包截断后落盘）。
type Record struct {
	Time             time.Time
	RequestID        string
	Account          string // 只放 uid 前 8 位
	Model            string
	Conversation     string // 会话键前 8 字节（空 = 客户端没带）
	Stream           bool
	PromptTokens     int64
	MissTokens       int64
	CompletionTokens int64
	Credit           float64
	Duration         time.Duration
	Body             []byte
}

// row 落盘结构（Body 用 string，便于 JSON 阅读；已截断）。
type row struct {
	Time             string  `json:"time"`
	RequestID        string  `json:"request_id,omitempty"`
	Account          string  `json:"account,omitempty"`
	Model            string  `json:"model,omitempty"`
	Conversation     string  `json:"conversation,omitempty"`
	Stream           bool    `json:"stream"`
	PromptTokens     int64   `json:"prompt_tokens"`
	MissTokens       int64   `json:"miss_tokens"`
	CompletionTokens int64   `json:"completion_tokens,omitempty"`
	Credit           float64 `json:"credit,omitempty"`
	DurationMS       int64   `json:"duration_ms"`
	BodyBytes        int     `json:"body_bytes"`
	BodyTruncated    bool    `json:"body_truncated"`
	Stats            Stats   `json:"stats"`
	Body             string  `json:"body,omitempty"`
}

// Sampler 采样器（并发安全；未启用时所有方法都是廉价 no-op）。
type Sampler struct {
	cfg Config

	mu        sync.Mutex
	day       string
	count     int
	file      *os.File
	buf       *bufio.Writer
	lastErr   string
	lastErrAt time.Time

	now func() time.Time // 测试注入
}

// New 构造采样器；非法/缺省配置就地归一，不报错（采样是可选诊断能力，
// 不该因为一个数值没配好就让网关起不来）。
func New(cfg Config) *Sampler {
	if cfg.MinPromptTokens <= 0 {
		cfg.MinPromptTokens = defaultMinPromptTokens
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = defaultMaxBytes
	}
	if cfg.MaxPerDay <= 0 {
		cfg.MaxPerDay = defaultMaxPerDay
	}
	if cfg.RetentionDays <= 0 {
		cfg.RetentionDays = defaultRetentionDays
	}
	s := &Sampler{cfg: cfg, now: time.Now}
	if s.Enabled() {
		s.prune()
	}
	return s
}

// Enabled 报告是否真的会落样本（开关 + 目录都就绪）。
func (s *Sampler) Enabled() bool {
	return s != nil && s.cfg.Enabled && strings.TrimSpace(s.cfg.Dir) != ""
}

// Wants 判定本次请求是否需要采样：整段未命中 + 达到阈值。
// 与 cacheMissSignal 的判据同源，但这里不看「模型此前是否命中过」——评估压缩
// 需要的是原始样本，不是可行动告警。
func (s *Sampler) Wants(promptTokens, cacheHit int64) bool {
	return s.Enabled() && cacheHit == 0 && promptTokens >= int64(s.cfg.MinPromptTokens)
}

// Describe 返回一行可打印的配置摘要（启动日志用）。
func (s *Sampler) Describe() string {
	if s == nil {
		return "disabled"
	}
	if !s.Enabled() {
		return "disabled"
	}
	return fmt.Sprintf("dir=%s min_prompt=%d max_bytes=%d max_per_day=%d retention=%dd",
		s.cfg.Dir, s.cfg.MinPromptTokens, s.cfg.MaxBytes, s.cfg.MaxPerDay, s.cfg.RetentionDays)
}

// Record 落一条样本；任何错误只打日志（限频），绝不影响请求本身。
func (s *Sampler) Record(rec Record) {
	if !s.Enabled() {
		return
	}
	if rec.Time.IsZero() {
		rec.Time = s.now()
	}
	body, truncated := truncateUTF8(rec.Body, s.cfg.MaxBytes)
	out := row{
		Time:             rec.Time.Format(time.RFC3339Nano),
		RequestID:        rec.RequestID,
		Account:          rec.Account,
		Model:            rec.Model,
		Conversation:     rec.Conversation,
		Stream:           rec.Stream,
		PromptTokens:     rec.PromptTokens,
		MissTokens:       rec.MissTokens,
		CompletionTokens: rec.CompletionTokens,
		Credit:           rec.Credit,
		DurationMS:       rec.Duration.Milliseconds(),
		BodyBytes:        len(rec.Body),
		BodyTruncated:    truncated,
		Stats:            computeStats(rec.Body),
		Body:             string(body),
	}
	raw, err := json.Marshal(out)
	if err != nil {
		s.noteErr(err)
		return
	}
	s.write(rec.Time, raw)
}

// write 加锁落盘（按日切换文件 + 每日上限）。
func (s *Sampler) write(now time.Time, raw []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	day := now.Format("2006-01-02")
	if s.day != day {
		s.closeLocked()
		s.day = day
		s.count = 0
		s.pruneLocked()
	}
	if s.count >= s.cfg.MaxPerDay {
		return
	}
	if s.file == nil {
		if err := s.openLocked(day); err != nil {
			s.noteErrLocked(err)
			return
		}
	}
	if _, err := s.buf.Write(raw); err != nil {
		s.noteErrLocked(err)
		return
	}
	if err := s.buf.WriteByte('\n'); err != nil {
		s.noteErrLocked(err)
		return
	}
	if err := s.buf.Flush(); err != nil { // 样本量小，逐条 flush 换崩溃安全
		s.noteErrLocked(err)
		return
	}
	s.count++
}

func (s *Sampler) openLocked(day string) error {
	if err := os.MkdirAll(s.cfg.Dir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(s.cfg.Dir, filePrefix+day+".jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	s.file = f
	s.buf = bufio.NewWriterSize(f, 32<<10)
	return nil
}

func (s *Sampler) closeLocked() {
	if s.buf != nil {
		_ = s.buf.Flush()
	}
	if s.file != nil {
		_ = s.file.Close()
	}
	s.file = nil
	s.buf = nil
}

// Close 刷盘并关文件（进程退出/测试清理用）。
func (s *Sampler) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked()
}

// prune 清理超期样本（New 时一次；按日切文件时再清一次）。
func (s *Sampler) prune() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked()
}

func (s *Sampler) pruneLocked() {
	entries, err := os.ReadDir(s.cfg.Dir)
	if err != nil {
		if !os.IsNotExist(err) {
			s.noteErrLocked(err)
		}
		return
	}
	cutoff := s.now().AddDate(0, 0, -s.cfg.RetentionDays)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, filePrefix) || !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		info, err := entry.Info()
		if err != nil || info.ModTime().After(cutoff) {
			continue
		}
		_ = os.Remove(filepath.Join(s.cfg.Dir, name))
	}
}

// noteErr 限频错误日志：写盘失败不该把面板日志刷爆。
func (s *Sampler) noteErr(err error) {
	if s == nil || err == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.noteErrLocked(err)
}

func (s *Sampler) noteErrLocked(err error) {
	if err == nil {
		return
	}
	msg := err.Error()
	now := s.now()
	if msg == s.lastErr && now.Sub(s.lastErrAt) < errLogEvery {
		return
	}
	s.lastErr, s.lastErrAt = msg, now
	log.Printf("WARN: [prompt-sample] 样本落盘失败（不影响转发）: %v", err)
}

// truncateUTF8 截到 max 字节，回退到合法 rune 边界；返回是否截断。
func truncateUTF8(b []byte, max int) ([]byte, bool) {
	if max <= 0 || len(b) <= max {
		return b, false
	}
	cut := b[:max]
	for len(cut) > 0 && !utf8.Valid(cut) {
		cut = cut[:len(cut)-1]
	}
	return cut, true
}

// dynamicHeadPatterns 开头「每次都会变」的特征：命中任意一条就认为该前缀天然
// 不可复用（除非把它挪走），压缩救不了。
var dynamicHeadPatterns = []*regexp.Regexp{
	regexp.MustCompile(`\b20\d{2}[-/]\d{1,2}[-/]\d{1,2}\b`),              // 2026-12-07
	regexp.MustCompile(`\b\d{1,2}:\d{2}:\d{2}\b`),                        // 13:26:02
	regexp.MustCompile(`\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}`), // UUID
	regexp.MustCompile(`\b1[6-9]\d{11}\b`),                               // 毫秒时间戳
	regexp.MustCompile(`\b\d{10}\b`),                                     // 秒级时间戳
}

// computeStats 解析请求体并算结构统计；不可解析时返回零值（不阻断落盘）。
func computeStats(body []byte) Stats {
	var st Stats
	if len(body) == 0 {
		return st
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return st
	}
	seen := map[[32]byte]bool{}
	addBlock := func(s string) {
		if s == "" {
			return
		}
		sum := sha256.Sum256([]byte(s))
		if seen[sum] {
			st.DuplicateBytes += len(s)
			return
		}
		seen[sum] = true
	}
	var system strings.Builder
	if msgs, ok := obj["messages"].([]any); ok {
		st.Messages = len(msgs)
		st.Roles = make(map[string]int, 4)
		for _, mv := range msgs {
			msg, ok := mv.(map[string]any)
			if !ok {
				continue
			}
			role, _ := msg["role"].(string)
			if role != "" {
				st.Roles[role]++
			}
			text := textOf(msg["content"])
			st.ContentBytes += len(text)
			addBlock(text)
			if role == "system" || role == "developer" {
				system.WriteString(text)
				st.SystemBytes += len(text)
			}
		}
	}
	// Anthropic 风格顶层 system（string 或 block 数组）。
	if _, ok := obj["messages"].([]any); !ok || st.SystemBytes == 0 {
		if top, ok := obj["system"]; ok {
			text := textOf(top)
			system.WriteString(text)
			st.SystemBytes += len(text)
			st.ContentBytes += len(text)
			addBlock(text)
		}
	}
	if tools, ok := obj["tools"].([]any); ok {
		st.ToolDefs = len(tools)
		for _, tv := range tools {
			raw, err := json.Marshal(tv)
			if err != nil {
				continue
			}
			st.ToolDefsBytes += len(raw)
			addBlock(string(raw))
		}
	}
	head := system.String()
	if head == "" {
		head = string(body)
	}
	preview := []rune(head)
	if len(preview) > 240 {
		preview = preview[:240]
	}
	st.HeadPreview = string(preview)
	probe := head
	if len(probe) > 2048 {
		probe = probe[:2048]
	}
	for _, re := range dynamicHeadPatterns {
		if re.MatchString(probe) {
			st.DynamicHead = true
			break
		}
	}
	return st
}

// textOf 从 content 里取纯文本：字符串直接用；block 数组拼 text 字段。
func textOf(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []any:
		var b strings.Builder
		for _, part := range t {
			if m, ok := part.(map[string]any); ok {
				if s, ok := m["text"].(string); ok {
					b.WriteString(s)
				}
			}
		}
		return b.String()
	}
	return ""
}
