package main

import "testing"

// TestPromptSampleDefaults 采样默认关闭（诊断能力不能默认开），阈值/上限带推荐值。
func TestPromptSampleDefaults(t *testing.T) {
	c := Default()
	if err := c.normalize(); err != nil {
		t.Fatal(err)
	}
	ps := c.PromptSample
	if ps.Enabled {
		t.Fatalf("prompt_sample.enabled default = true, want false: %+v", ps)
	}
	if ps.MinPromptTokens != 8000 || ps.MaxBytes != 32768 || ps.MaxPerDay != 200 || ps.RetentionDays != 3 {
		t.Fatalf("prompt_sample defaults = %+v", ps)
	}
	if ps.Dir != "" {
		t.Fatalf("prompt_sample.dir default = %q, want empty (resolved from state_file)", ps.Dir)
	}
}

// TestPromptSampleConfigured 显式配置被完整采纳（含 dir 覆盖）。
func TestPromptSampleConfigured(t *testing.T) {
	raw := `{"prompt_sample":{"enabled":true,"dir":"/tmp/samples","min_prompt_tokens":20000,"max_bytes":65536,"max_per_day":50,"retention_days":1}}`
	c, err := ParseConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	ps := c.PromptSample
	if !ps.Enabled || ps.Dir != "/tmp/samples" || ps.MinPromptTokens != 20000 ||
		ps.MaxBytes != 65536 || ps.MaxPerDay != 50 || ps.RetentionDays != 1 {
		t.Fatalf("configured prompt_sample = %+v", ps)
	}
}

// TestPromptSampleFallback 非正值回落推荐值（0 在采样里没有合理语义）。
func TestPromptSampleFallback(t *testing.T) {
	raw := `{"prompt_sample":{"enabled":true,"min_prompt_tokens":0,"max_bytes":-1,"max_per_day":0,"retention_days":0}}`
	c, err := ParseConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	ps := c.PromptSample
	if ps.MinPromptTokens != 8000 || ps.MaxBytes != 32768 || ps.MaxPerDay != 200 || ps.RetentionDays != 3 {
		t.Fatalf("prompt_sample fallback = %+v", ps)
	}
}

// TestPromptSampleUnknownKeyPreserved 面板保存走 mergeConfigMaps，新段落必须能被
// 校验通过并保留（否则用户在面板点保存会把这节洗掉）。
func TestPromptSampleRoundTrip(t *testing.T) {
	raw := `{"listen":":7863","prompt_sample":{"enabled":false,"min_prompt_tokens":12000}}`
	c, err := ParseConfig([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if c.PromptSample.MinPromptTokens != 12000 {
		t.Fatalf("min_prompt_tokens = %d", c.PromptSample.MinPromptTokens)
	}
}
