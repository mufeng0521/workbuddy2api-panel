// credit_floor_config_test.go pool.credit_floor 配置测试：
// 默认 0（关闭，零回归）/ 文件覆盖 / 负值钳 0 / 大值合法。
package main

import (
	"os"
	"path/filepath"
	"testing"
)

// TestCreditFloorDefault 键缺席 → 默认 0（保底关闭，行为与引入前一致）。
func TestCreditFloorDefault(t *testing.T) {
	c := Default()
	if err := c.normalize(); err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if c.Pool.CreditFloor != 0 {
		t.Errorf("credit_floor=%d want 0 (default off)", c.Pool.CreditFloor)
	}
}

// TestCreditFloorParsedFromFile 显式配置覆盖默认。
func TestCreditFloorParsedFromFile(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "c.json")
	os.WriteFile(fp, []byte(`{"pool":{"credit_floor":100}}`), 0o600)
	c, err := Load(fp)
	if err != nil {
		t.Fatal(err)
	}
	if c.Pool.CreditFloor != 100 {
		t.Errorf("credit_floor=%d want 100", c.Pool.CreditFloor)
	}
}

// TestCreditFloorNegativeClamped 负值钳 0（非法即关闭，不报错：老配置误写不炸启动）。
func TestCreditFloorNegativeClamped(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "c.json")
	os.WriteFile(fp, []byte(`{"pool":{"credit_floor":-5}}`), 0o600)
	c, err := Load(fp)
	if err != nil {
		t.Fatal(err)
	}
	if c.Pool.CreditFloor != 0 {
		t.Errorf("credit_floor=%d want 0 (negative clamped)", c.Pool.CreditFloor)
	}
}

// TestDailyCreditLimitConfigDefaultsAndNormalize 日消耗积分上限配置：
// 缺键默认 400/50；显式 0 保持 0（不被 normalize 覆盖回默认）；负值钳 0。
func TestDailyCreditLimitConfigDefaultsAndNormalize(t *testing.T) {
	t.Run("empty_json_defaults", func(t *testing.T) {
		c, err := ParseConfig([]byte(`{}`))
		if err != nil {
			t.Fatalf("ParseConfig: %v", err)
		}
		if c.Pool.DailyCreditLimitCN != 400 || c.Pool.DailyCreditLimitGlobal != 50 {
			t.Errorf("daily limits=%d/%d want 400/50", c.Pool.DailyCreditLimitCN, c.Pool.DailyCreditLimitGlobal)
		}
	})

	t.Run("legacy_config_without_keys", func(t *testing.T) {
		dir := t.TempDir()
		fp := filepath.Join(dir, "c.json")
		os.WriteFile(fp, []byte(`{"pool":{"credit_floor":100}}`), 0o600)
		c, err := Load(fp)
		if err != nil {
			t.Fatal(err)
		}
		if c.Pool.DailyCreditLimitCN != 400 || c.Pool.DailyCreditLimitGlobal != 50 {
			t.Errorf("legacy daily limits=%d/%d want 400/50", c.Pool.DailyCreditLimitCN, c.Pool.DailyCreditLimitGlobal)
		}
	})

	t.Run("explicit_zero_kept", func(t *testing.T) {
		c, err := ParseConfig([]byte(`{"pool":{"daily_credit_limit_cn":0,"daily_credit_limit_global":0}}`))
		if err != nil {
			t.Fatalf("ParseConfig: %v", err)
		}
		if c.Pool.DailyCreditLimitCN != 0 || c.Pool.DailyCreditLimitGlobal != 0 {
			t.Errorf("explicit zero daily limits=%d/%d want 0/0", c.Pool.DailyCreditLimitCN, c.Pool.DailyCreditLimitGlobal)
		}
	})

	t.Run("negative_clamped", func(t *testing.T) {
		c, err := ParseConfig([]byte(`{"pool":{"daily_credit_limit_cn":-10,"daily_credit_limit_global":-10}}`))
		if err != nil {
			t.Fatalf("ParseConfig: %v", err)
		}
		if c.Pool.DailyCreditLimitCN != 0 || c.Pool.DailyCreditLimitGlobal != 0 {
			t.Errorf("negative daily limits=%d/%d want 0/0", c.Pool.DailyCreditLimitCN, c.Pool.DailyCreditLimitGlobal)
		}
	})
}
