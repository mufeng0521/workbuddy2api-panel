package pool

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
)

// ---------------------------------------------------------------------------
// 6004 模型级 limit 独立冷却（issue：多模型独立计时）
// ---------------------------------------------------------------------------

// TestModelCooldownsIndependent 核心：模型 A 触发 6004（重置 2h 后），模型 B 再触发
// 6004（重置 1h 后）→
//  1. A 的冷却独立保留：1h 后 A 仍在限额中、B 已恢复；
//  2. until（全账号级）不被任何模型的 6004 覆盖。
func TestModelCooldownsIndependent(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	base := time.Now()
	resetA := base.Add(2 * time.Hour)
	resetB := base.Add(1 * time.Hour)

	p.mu.Lock()
	e := p.byUID["u1"]
	e.modelCooldowns = map[string]modelCooldown{
		"glm-5.3": {Until: resetA, ResetAt: resetA},
		"hy3-x":   {Until: resetB, ResetAt: resetB},
	}
	p.mu.Unlock()

	now := base.Add(90 * time.Minute)
	if e.healthyForModel(now, "glm-5.3") {
		t.Fatalf("90m 后 A(glm-5.3, reset 2h) 仍应限额中，但 healthyForModel 放行了")
	}
	if !e.healthyForModel(now, "hy3-x") {
		t.Fatalf("90m 后 B(hy3-x, reset 1h) 应已恢复，但 healthyForModel 仍拦截")
	}
	if !e.until.IsZero() {
		t.Errorf("until=%v 应为零值（6004 模型级冷却不写 until）", e.until)
	}
}

// TestModelCooldownsBDoesNotOverwriteA 模型 B 触发 6004 后，A 的冷却截止不被覆盖：
// 这是本 issue 的核心——旧实现用单 until 字段，B 会覆盖 A。
func TestModelCooldownsBDoesNotOverwriteA(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	resetA := time.Now().Add(2 * time.Hour)
	// 模拟真实路径两次 6004：A(2h) 然后 B(1h)。
	p.CooldownSoftForModel("u1", 600*time.Second, resetA, "glm-5.3", "6004 model rate limit")
	p.CooldownSoftForModel("u1", 600*time.Second, time.Now().Add(1*time.Hour), "hy3-x", "6004 model rate limit")

	p.mu.RLock()
	e := p.byUID["u1"]
	mcA, okA := e.modelCooldowns["glm-5.3"]
	until := e.until
	p.mu.RUnlock()
	if !okA {
		t.Fatalf("A(glm-5.3) 的模型冷却条目丢失（被 B 覆盖？）")
	}
	if d := mcA.Until.Sub(resetA); d < -time.Second || d > time.Second {
		t.Errorf("A until=%v want ~%v（B 的冷却不得覆盖 A 的截止）", mcA.Until, resetA)
	}
	if !until.IsZero() {
		t.Errorf("until=%v 应为零值（6004 从不写账号级 until）", until)
	}
}

// TestCooldownSoftForModelDoesNotClobberUntil 带解析时间的 6004 不写 until
// （否则全账号级冷却被模型重置时间污染），只写 modelCooldowns[model]。
func TestCooldownSoftForModelDoesNotClobberUntil(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	reset := time.Now().Add(30 * time.Minute)
	p.CooldownSoftForModel("u1", 600*time.Second, reset, "glm-5.3", "6004 model rate limit")
	p.mu.RLock()
	e := p.byUID["u1"]
	until := e.until
	mc, ok := e.modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if !until.IsZero() {
		t.Errorf("until=%v 应零值（6004 不写 until）", until)
	}
	if !ok || mc.Until.IsZero() {
		t.Errorf("modelCooldowns[glm-5.3]=%+v ok=%v，应已记录模型冷却", mc, ok)
	}
}

// TestCooldownSoftForModelCapsUntilKeepsResetAt 6004 写 modelCooldowns：
// until 截断到 soft_rate_max，reset_at 保留上游原始墙钟（issue #36 台账语义迁移）。
func TestCooldownSoftForModelCapsUntilKeepsResetAt(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.SetSoftRateMax(10 * time.Minute)
	reset := time.Now().Add(2 * time.Hour) // 远超封顶 → until 截断到 10m，reset_at 保留 2h
	p.CooldownSoftForModel("u1", 600*time.Second, reset, "glm-5.3", "6004 model rate limit")
	p.mu.RLock()
	mc, ok := p.byUID["u1"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if !ok {
		t.Fatal("modelCooldowns 缺少 glm-5.3")
	}
	if rem := mc.Until.Sub(time.Now()); rem <= 0 || rem > 10*time.Minute+time.Second {
		t.Errorf("Until 应在 (0,10m] 区间，实际剩余 %v", rem)
	}
	if d := mc.ResetAt.Sub(reset); d < -time.Second || d > time.Second {
		t.Errorf("ResetAt=%v want ~2h 后=%v", mc.ResetAt, reset)
	}
}

// TestHealthyForModelAfterModelSpecific6004 6004 只锁该模型：
// 账号对触发模型不可选、对其他模型仍可选（issue #31 豁免保持）；账号级 healthy 仍真。
func TestHealthyForModelAfterModelSpecific6004(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	reset := time.Now().Add(30 * time.Minute)
	p.CooldownSoftForModel("u1", 600*time.Second, reset, "glm-5.3", "6004 model rate limit")
	p.mu.RLock()
	e := p.byUID["u1"]
	p.mu.RUnlock()

	now := time.Now()
	if e.healthyForModel(now, "glm-5.3") {
		t.Fatal("触发模型 glm-5.3 应不可选")
	}
	if !e.healthyForModel(now, "hy3-x") {
		t.Fatal("其他模型 hy3-x 应可选（模型豁免）")
	}
	if !e.healthy(now) {
		t.Fatal("账号级 healthy 应仍 true（6004 只锁模型，不锁账号）")
	}
}

// TestModelCooldownsTwoLimitsBothBlock 同一账号两个模型同时 6004：这两个模型都不可选
// （无账号级冷却），其他模型仍可选。
func TestModelCooldownsTwoLimitsBothBlock(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	resetA := time.Now().Add(2 * time.Hour)
	resetB := time.Now().Add(2 * time.Hour)
	p.mu.Lock()
	e := p.byUID["u1"]
	e.modelCooldowns = map[string]modelCooldown{
		"glm-5.3": {Until: resetA, ResetAt: resetA},
		"hy3-x":   {Until: resetB, ResetAt: resetB},
	}
	p.mu.Unlock()

	now := time.Now()
	if e.healthyForModel(now, "glm-5.3") {
		t.Fatal("glm-5.3 应被自身冷却拦截")
	}
	if e.healthyForModel(now, "hy3-x") {
		t.Fatal("hy3-x 应被自身冷却拦截")
	}
	if !e.healthyForModel(now, "other") {
		t.Fatal("other 模型应可选（多模型限流不应让账号级不可选）")
	}
}

// TestModelCooldownsPreservedByNoteSuccess 成功（NoteSuccess）不得清除模型级 6004 冷却：
// 若清除，B 模型成功会抹掉 A 模型的独立冷却——正是本 issue 要修的核心缺陷。
func TestModelCooldownsPreservedByNoteSuccess(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	resetA := time.Now().Add(2 * time.Hour)
	p.CooldownSoftForModel("u1", 600*time.Second, resetA, "glm-5.3", "6004 model rate limit")
	p.NoteSuccess("u1") // 其他模型成功
	p.mu.RLock()
	mc, ok := p.byUID["u1"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if !ok {
		t.Fatalf("NoteSuccess 后 A(glm-5.3) 独立冷却被清除——模型独立性被破坏")
	}
	if d := mc.Until.Sub(resetA); d < -time.Second || d > time.Second {
		t.Errorf("A until=%v want ~%v（不得被 NoteSuccess 干扰）", mc.Until, resetA)
	}
}

// TestModelCooldownsSurviveRevive 签到/余额刷新解冻（reviveCoolingLocked）不得清
// 模型级 6004 冷却——限流的恢复证据是上游重置墙钟到期，不是余额恢复；余额刷新
// 周期任务每 5 分钟经 ReenableIfCredits 到达这里，若在此清台账，撞限号会被误判
// 健康、重新选中再撞 429，全池冷却保护形同虚设（两号池实测复现：expiring==0 的
// 号每 5 分钟被抹一次台账，expiring>0 的号走 SetCreditsDetailed 幸免，行为不对称）。
func TestModelCooldownsSurviveRevive(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownSoftForModel("u1", 600*time.Second, time.Now().Add(time.Hour), "glm-5.3", "6004")
	p.ReenableIfCredits("u1", 500, 0)
	p.mu.RLock()
	mc, ok := p.byUID["u1"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if !ok {
		t.Fatal("revive 后 modelCooldowns[glm-5.3] 应保留——余额恢复不构成限流解除证据")
	}
	if rem := time.Until(mc.Until); rem < 55*time.Minute || rem > time.Hour+time.Minute {
		t.Errorf("6004 until 应保持 ~1h 不变, got remaining=%v", rem)
	}
}

// TestModelCooldownsLazyCleanup 已过期的模型冷却在 pick（写锁路径）时被惰性清理。
func TestModelCooldownsLazyCleanup(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.mu.Lock()
	e := p.byUID["u1"]
	e.modelCooldowns = map[string]modelCooldown{
		"old": {Until: time.Now().Add(-time.Minute), ResetAt: time.Now().Add(-time.Minute)},
	}
	p.mu.Unlock()
	got := p.PickExcludingForModel(nil, "fresh")
	if got == nil || got.UID != "u1" {
		t.Fatalf("过期模型冷却不应拦截 u1, got %+v", got)
	}
	p.mu.RLock()
	_, still := e.modelCooldowns["old"]
	p.mu.RUnlock()
	if still {
		t.Error("过期模型冷却条目应在 pick 时被清理")
	}
}

// TestModelCooldownsExpiredAllowsSameModel 过期后同模型请求也放行（read 路径无清理也可选）。
func TestModelCooldownsExpiredAllowsSameModel(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.mu.Lock()
	e := p.byUID["u1"]
	e.modelCooldowns = map[string]modelCooldown{
		"glm-5.3": {Until: time.Now().Add(-time.Nanosecond), ResetAt: time.Now().Add(-time.Nanosecond)},
	}
	p.mu.Unlock()
	if !e.healthyForModel(time.Now(), "glm-5.3") {
		t.Fatal("过期后同模型请求应放行")
	}
}

// TestRateLimitedModelsMultiModel 6004 多模型同时限流 → /status 台账全部展示。
func TestRateLimitedModelsMultiModel(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	resetA := time.Now().Add(2 * time.Hour)
	resetB := time.Now().Add(1 * time.Hour)
	p.mu.Lock()
	e := p.byUID["u1"]
	e.modelCooldowns = map[string]modelCooldown{
		"glm-5.3": {Until: resetA, ResetAt: resetA, Reason: "6004 model rate limit"},
		"hy3-x":   {Until: resetB, ResetAt: resetB, Reason: "6004 model rate limit"},
	}
	p.mu.Unlock()

	st, ok := p.Status("u1")
	if !ok {
		t.Fatal("status missing")
	}
	if len(st.RateLimitedModels) != 2 {
		t.Fatalf("rate_limited_models=%+v want 2 行", st.RateLimitedModels)
	}
	wantModels := map[string]bool{"glm-5.3": true, "hy3-x": true}
	for _, row := range st.RateLimitedModels {
		if !wantModels[row.Model] {
			t.Errorf("unexpected row model=%q", row.Model)
		}
		if row.Kind != "rate_limit" {
			t.Errorf("%s kind=%q want rate_limit", row.Model, row.Kind)
		}
		delete(wantModels, row.Model)
	}
	if len(wantModels) != 0 {
		t.Errorf("缺行: %v", wantModels)
	}
}

// 无重置时间的 6004 只写 AuditOnly 台账：账号页可见，但不得改变模型路由。
func TestModelRateLimitAuditDoesNotAffectRouting(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownSoftRate("u1", time.Minute, time.Time{}, "429 rate limit")
	p.RecordModelRateLimitAudit("u1", "glm-5.3", "6004 model rate limit (reset unknown)")

	p.mu.Lock()
	e := p.byUID["u1"]
	mc, ok := e.modelCooldowns["glm-5.3"]
	if ok && mc.AuditOnly {
		mc.Until = time.Now().Add(time.Hour)
		e.modelCooldowns["glm-5.3"] = mc
	}
	p.mu.Unlock()
	if !ok || !mc.AuditOnly {
		t.Fatalf("audit entry missing: %+v ok=%v", mc, ok)
	}
	if e.modelCooled(time.Now(), "glm-5.3") {
		t.Fatal("AuditOnly 台账不得参与 modelCooled")
	}
	if e.modelExempt() {
		t.Fatal("仅 AuditOnly 台账不得让账号进入模型豁免形态")
	}

	st, _ := p.Status("u1")
	if len(st.RateLimitedModels) != 1 || st.RateLimitedModels[0].Kind != "rate_limit" {
		t.Fatalf("audit status = %+v, want one rate_limit row", st.RateLimitedModels)
	}
}

// 11102 负缓存**不进账号卡台账**（RateLimitedModels），但必须在「模型锁池」视图里
// 仍然可见——卡片只留真实限流（6004），路由细节交给 ModelLockView。
// 背景（ds-flash 实案）：一个网关根本不提供的模型名，会让整池每个号都吃一条 11102，
// 于是每张卡上都挂一串「预计 N 后重试」的假状态，把真正的限流淹掉。
func TestRateLimitedModelKindModelUnavailable(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.BlockModelBackoff("u1", "missing-model", "11102 model unavailable")
	st, _ := p.Status("u1")
	if len(st.RateLimitedModels) != 0 {
		t.Fatalf("11102 不应出现在账号卡台账: %+v", st.RateLimitedModels)
	}
	found := false
	for _, row := range p.ModelLockView() {
		if row.Model == "missing-model" {
			found = true
		}
	}
	if !found {
		t.Fatal("ModelLockView 应保留 11102 锁池行（卡片不显示 != 运维看不见）")
	}
	// 6004 真实限流仍要在卡片台账里出现，kind=rate_limit。
	p.Add(&auth.Auth{UID: "u2"})
	p.CooldownSoftForModel("u2", time.Minute, time.Now().Add(time.Hour), "glm-5.3", "6004 model rate limit")
	st2, _ := p.Status("u2")
	if len(st2.RateLimitedModels) != 1 || st2.RateLimitedModels[0].Kind != "rate_limit" {
		t.Fatalf("6004 台账行丢失: %+v", st2.RateLimitedModels)
	}
}

// AuditOnly 标记必须跨重启保留，否则无重置时间的 6004 展示项会失忆并参与路由。
func TestModelRateLimitAuditPersists(t *testing.T) {
	dir := t.TempDir()
	fp := dir + "/state.json"
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownSoftRate("u1", time.Minute, time.Time{}, "429 rate limit")
	p.RecordModelRateLimitAudit("u1", "glm-5.3", "6004 model rate limit (reset unknown)")
	p.Flush()

	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	p2.mu.RLock()
	mc, ok := p2.byUID["u1"].modelCooldowns["glm-5.3"]
	p2.mu.RUnlock()
	if !ok || !mc.AuditOnly {
		t.Fatalf("audit entry not restored: %+v ok=%v", mc, ok)
	}
	if p2.byUID["u1"].modelExempt() {
		t.Fatal("restored AuditOnly entry must not create model exemption")
	}
}

// TestRateLimitedModelsMultiModelStableOutput 多模型台账行按模型名排序（稳定输出）。
func TestRateLimitedModelsMultiModelStableOutput(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	resetA := time.Now().Add(2 * time.Hour)
	resetB := time.Now().Add(1 * time.Hour)
	p.mu.Lock()
	e := p.byUID["u1"]
	e.modelCooldowns = map[string]modelCooldown{
		"hy3-x":   {Until: resetB, ResetAt: resetB, Reason: "r"},
		"glm-5.3": {Until: resetA, ResetAt: resetA, Reason: "r"},
	}
	p.mu.Unlock()
	st, _ := p.Status("u1")
	got := []string{st.RateLimitedModels[0].Model, st.RateLimitedModels[1].Model}
	want := []string{"glm-5.3", "hy3-x"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("rows=%v want sorted %v", got, want)
	}
}

// TestRateLimitedModelsEachModelHasOwnUntil 台账行 Until = 该模型独立冷却截止，
// Status.Until（账号级）不受 6004 影响（无账号级冷却时为零值）。
func TestRateLimitedModelsEachModelHasOwnUntil(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	resetA := time.Now().Add(2 * time.Hour)
	resetB := time.Now().Add(1 * time.Hour)
	p.mu.Lock()
	e := p.byUID["u1"]
	e.modelCooldowns = map[string]modelCooldown{
		"glm-5.3": {Until: resetA, ResetAt: resetA, Reason: "r"},
		"hy3-x":   {Until: resetB, ResetAt: resetB, Reason: "r"},
	}
	p.mu.Unlock()
	st, ok := p.Status("u1")
	if !ok {
		t.Fatal("status missing")
	}
	if !st.Until.IsZero() {
		t.Fatalf("Status.Until 应零值（无账号级冷却），got %v", st.Until)
	}
	for _, row := range st.RateLimitedModels {
		want := resetA
		if row.Model == "hy3-x" {
			want = resetB
		}
		if d := row.Until.Sub(want); d < -time.Second || d > time.Second {
			t.Errorf("%s row.Until=%v want ~%v", row.Model, row.Until, want)
		}
	}
}

// TestModelCooldownsPickSkipsLimitedModel 被模型 X 6004 的账号，请求 X 时选到别的号，
// 请求其他模型时可选到该号（模型豁免进入 normal 选号）。
func TestModelCooldownsPickSkipsLimitedModel(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 1000, 0)
	p.SetCredits("u2", 1, 0)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.CooldownSoftForModel("u1", time.Minute, time.Now().Add(5*time.Minute), "glm-5.3", "6004")
	if got := p.PickExcludingForModel(nil, "glm-5.3"); got == nil || got.UID != "u2" {
		t.Fatalf("glm-5.3 请求应跳过 u1, got %+v", got)
	}
	if got := p.PickExcludingForModel(nil, "hy3-x"); got == nil || got.UID != "u1" {
		t.Fatalf("hy3-x 请求应豁免 u1, got %+v", got)
	}
}

// TestServableNowModelCooldownStillServable 单模型 6004 限流不破坏探活（池还可服务），
// 全账号冷却（until）则不可服务。
func TestServableNowModelCooldownStillServable(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownSoftForModel("u1", time.Minute, time.Now().Add(5*time.Minute), "glm-5.3", "6004")
	if !p.ServableNow() {
		t.Fatal("6004 模型冷却不锁账号，ServableNow 应 true")
	}
}

// ---------------------------------------------------------------------------
// healthyForModel 优先级（全账号级先判，模型级 6004 后判）
// ---------------------------------------------------------------------------

// TestHealthyForModelAccountCooledBeatsModelNotCooled 全账号冷却（until）优先于模型
// 独立冷却：账号级 until 未到期的账号，即使该模型没有 6004 独立冷却也不可选
// （旧实现先查 modelCooled 再查 healthy，逻辑上等价的短路位置不同；锁死新语义：
// 全账号冷却优先）。
func TestHealthyForModelAccountCooledBeatsModelNotCooled(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolSoft, time.Hour, "429 rate limit") // 全账号级 until 冷却，无 modelCooldowns
	p.mu.RLock()
	e := p.byUID["u1"]
	p.mu.RUnlock()

	if e.healthyForModel(time.Now(), "glm-5.3") {
		t.Fatal("全账号 until 冷却中且模型无独立冷却：该模型也不可选（全账号冷却优先）")
	}
	if e.healthyForModel(time.Now(), "") {
		t.Fatal("空模型名同样不可选（等价 healthy 短路到全账号冷却）")
	}
}

// TestHealthyForModelAccountCooledWithModelCooldownStillBlocked 全账号冷却 + 该模型
// 也有 6004 独立冷却 → 不可选（无论哪条拦截都一致，优先级短路不误放行）。
func TestHealthyForModelAccountCooledWithModelCooldownStillBlocked(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolSoft, time.Hour, "429 rate limit")
	p.CooldownSoftForModel("u1", time.Minute, time.Now().Add(5*time.Minute), "glm-5.3", "6004")
	p.mu.RLock()
	e := p.byUID["u1"]
	p.mu.RUnlock()
	if e.healthyForModel(time.Now(), "glm-5.3") {
		t.Fatal("全账号冷却 + 模型独立冷却双拦截，仍应不可选")
	}
}

// TestHealthyForModelDisabledBeatsModelNotCooled disabled 是全账号级的最强冷却：
// 即使模型没有独立冷却也永不可选（disabled > 模型级）。
func TestHealthyForModelDisabledBeatsModelNotCooled(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Disable("u1", "session dead")
	p.mu.RLock()
	e := p.byUID["u1"]
	p.mu.RUnlock()
	if e.healthyForModel(time.Now(), "glm-5.3") {
		t.Fatal("disabled 账号即使模型无独立冷却也不可选")
	}
}

// TestHealthyForModelBreakerBeatsModelNotCooled 熔断（breakerUntil）是全账号级的
// 冷却：熔断期内即使模型没有独立冷却也不可选。
func TestHealthyForModelBreakerBeatsModelNotCooled(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.SetBreaker(1, time.Hour, time.Hour)
	p.NoteError("u1") // 触发熔断
	p.mu.RLock()
	e := p.byUID["u1"]
	bt := e.breakerUntil
	p.mu.RUnlock()
	if bt.IsZero() {
		t.Fatal("precondition: breaker should be open")
	}
	if e.healthyForModel(time.Now(), "glm-5.3") {
		t.Fatal("熔断期内即使模型无独立冷却也不可选")
	}
}

// TestHealthyForModelHealthyAccountNoModelCooldown 全账号健康 + 无任何模型独立冷却 →
// 所有模型都可选（基线）。
func TestHealthyForModelHealthyAccountNoModelCooldown(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.mu.RLock()
	e := p.byUID["u1"]
	p.mu.RUnlock()
	for _, m := range []string{"glm-5.3", "hy3-x", ""} {
		if !e.healthyForModel(time.Now(), m) {
			t.Errorf("健康账号对模型 %q 应可选", m)
		}
	}
}

// TestHealthyForModelAccountCooledAllowsNothingAfterUntil 优先级锁死的另一端：
// 全账号 until 冷却到期后，模型无独立冷却的请求恢复正常（模型级判定接管）。
func TestHealthyForModelAccountCooledAllowsNothingAfterUntil(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolSoft, time.Millisecond, "429")
	p.mu.RLock()
	e := p.byUID["u1"]
	p.mu.RUnlock()
	// until 尚未到期：不可选（优先级：全账号级先判）。
	if e.healthyForModel(time.Now(), "glm-5.3") {
		t.Fatal("until 冷却内不可选")
	}
	// 等 until 过期：模型无独立冷却 → 恢复可选。
	time.Sleep(10 * time.Millisecond)
	if !e.healthyForModel(time.Now(), "glm-5.3") {
		t.Fatal("until 过期后应恢复可选")
	}
}

// TestHealthyForModelPriorityViaPick 端到端：全账号冷却中的账号即使对某模型无独立冷却
// 也不被选出；健康 + 仅该模型 6004 的账号走模型豁免（同一账号对不同模型口径分离）。
func TestHealthyForModelPriorityViaPick(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.Add(&auth.Auth{UID: "cooled"})
	p.Add(&auth.Auth{UID: "exempt"})
	p.SetCredits("cooled", 100, 0)
	p.SetCredits("exempt", 50, 0)
	p.SetRandomSource(func(n int64) int64 { return 0 }) // r=0 → 最高分 cooled
	// 探测窗口沿用默认 30s：cooled 的 20s 账号级冷却在窗口内可被兜底；exempt 的
	// 5m 模型级冷却超出窗口（模型级冷却现已并入兜底截止，见 pickEarliestExpiryLocked），
	// 不会被误捞。本用例测「全账号冷却 vs 模型豁免」优先级，不测窗口节流语义
	//（后者由 TestFallbackProbeWindowFiltersFarCooldown 覆盖）。
	p.SetFallbackProbeWindow(30 * time.Second)
	p.Cooldown("cooled", CoolSoft, 20*time.Second, "429") // 全账号级冷却，无模型级记录
	p.CooldownSoftForModel("exempt", time.Minute, time.Now().Add(5*time.Minute), "glm-5.3", "6004")

	// 请求 other：cooled 被全账号冷却拦截（即使无模型独立冷却），exempt 模型豁免
	// （6004 只锁 glm-5.3）→ 唯一候选 exempt。
	if got := p.PickExcludingForModel(nil, "other"); got == nil || got.UID != "exempt" {
		t.Fatalf("other 模型请求应豁免 exempt（全账号冷却的 cooled 仍拦截），got %+v", got)
	}
	// 请求 glm-5.3：cooled 全账号冷却拦截；exempt 自身 6004 拦截 → 无健康候选 →
	// 兜底跳过仍在模型冷却且超出探测窗口的 exempt，选窗口内账号级冷却的 cooled。
	if got := p.PickExcludingForModel(nil, "glm-5.3"); got == nil || got.UID != "cooled" {
		t.Fatalf("glm-5.3 请求：exempt 模型冷却超出探测窗口，兜底应选全账号冷却的 cooled，got %+v", got)
	}
}

// TestModelCooldownsNotPersisted modelCooldowns 运行态、不持久化（重启清零）。
func TestModelCooldownsPersist(t *testing.T) {
	// 6004 重置墙钟可长达数小时，跨重启是常态：model_cooldowns 持久化，
	// 恢复后 healthyForModel 不失忆（吸收上游 2f4c77b）。
	dir := t.TempDir()
	fp := dir + "/state.json"
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownSoftForModel("u1", time.Minute, time.Now().Add(5*time.Minute), "glm-5.3", "6004")
	p.Flush()
	raw, err := os.ReadFile(fp)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "model_cooldowns") {
		t.Errorf("state.json 应持久化 model_cooldowns: %s", raw)
	}
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	p2.mu.RLock()
	n := len(p2.byUID["u1"].modelCooldowns)
	p2.mu.RUnlock()
	if n != 1 {
		t.Errorf("重载后 modelCooldowns=%d want 1（持久化恢复）", n)
	}
}

// TestModelCooldownsPersistCompatOldState 旧 state.json 无 modelCooldowns 字段正常加载
// （缺字段零值，模型冷却清零退化为账号级，向后兼容）。
func TestModelCooldownsPersistCompatOldState(t *testing.T) {
	dir := t.TempDir()
	fp := dir + "/state.json"
	old := `{"accounts":{"u1":{"credits":100,"until":"2099-01-01T00:00:00Z","cool_kind":1}}}`
	if err := os.WriteFile(fp, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.mu.RLock()
	n := len(p.byUID["u1"].modelCooldowns)
	until := p.byUID["u1"].until
	p.mu.RUnlock()
	if n != 0 {
		t.Errorf("旧文件加载后 modelCooldowns=%d want 0", n)
	}
	if until.IsZero() {
		t.Error("旧文件 until 应照常加载（账号级冷却兼容）")
	}
}

// ---------------------------------------------------------------------------
// 全冷却兜底纳入模型级冷却（pickEarliestExpiryLocked）
// ---------------------------------------------------------------------------

// TestFallbackModelCooldownOutsideProbeWindow 全池账号仅处于该模型的模型级冷却
// （账号级 until 为零），且剩余冷却全部超出默认 30s 探测窗口 → 不再被全冷却
// 兜底误选中；换一个未冷却模型时账号仍可选（模型豁免不受影响）。
func TestFallbackModelCooldownOutsideProbeWindow(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	// u1：6004 模型级冷却 10m；u2：11102 负缓存默认 5m。均无账号级 until。
	p.CooldownSoftForModel("u1", time.Minute, time.Now().Add(10*time.Minute), "glm-5.3", "6004 model rate limit")
	p.BlockModelBackoff("u2", "glm-5.3", "11102 model [glm-5.3] service info not found")

	if got := p.PickExcludingForModel(nil, "glm-5.3"); got != nil {
		t.Fatalf("全池仅模型级冷却且都超出 30s 探测窗口，兜底应返回 nil，got %+v", got)
	}
	if got := p.PickExcludingForModel(nil, "other-model"); got == nil {
		t.Fatal("模型级冷却只锁 glm-5.3，换未冷却模型应正常选中")
	}
}

// TestFallbackModelCooldownWithinProbeWindow 模型级冷却进入探测窗口（默认 30s 内）
// 时仍允许被兜底探测：选模型冷却最早到期的账号，而非永远返回 nil。
func TestFallbackModelCooldownWithinProbeWindow(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.Add(&auth.Auth{UID: "far6004"})
	p.Add(&auth.Auth{UID: "far11102"})
	p.Add(&auth.Auth{UID: "soon"})
	p.CooldownSoftForModel("far6004", time.Minute, time.Now().Add(10*time.Minute), "glm-5.3", "6004 model rate limit")
	p.BlockModelBackoff("far11102", "glm-5.3", "11102 model [glm-5.3] service info not found")
	p.CooldownSoftForModel("soon", time.Minute, time.Now().Add(20*time.Second), "glm-5.3", "6004 model rate limit")

	got := p.PickExcludingForModel(nil, "glm-5.3")
	if got == nil || got.UID != "soon" {
		t.Fatalf("模型冷却 20s 在 30s 探测窗口内，应兜底选中 soon，got %+v", got)
	}
}

// TestFallbackModelCooldownDominatesLaterExpiry 账号级冷却只剩 10s（窗口内），但
// 请求模型自身冷却还剩 10m（窗口外）→ 合并截止取更晚者，兜底跳过该号。
func TestFallbackModelCooldownDominatesLaterExpiry(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.mu.Lock()
	e := p.byUID["u1"]
	e.until = time.Now().Add(10 * time.Second)
	e.coolKind = CoolSoft
	e.modelCooldowns = map[string]modelCooldown{
		"glm-5.3": {Until: time.Now().Add(10 * time.Minute), Reason: "6004 model rate limit"},
	}
	p.mu.Unlock()

	if got := p.PickExcludingForModel(nil, "glm-5.3"); got != nil {
		t.Fatalf("账号级 10s 但模型 10m 仍未到期，不应兜底探测该模型，got %+v", got)
	}
	// 同账号换未冷却模型：账号级 10s 在窗口内，仍可按账号级冷却兜底。
	if got := p.PickExcludingForModel(nil, "other-model"); got == nil || got.UID != "u1" {
		t.Fatalf("换未冷却模型应只看账号级 10s 冷却（窗口内），got %+v", got)
	}
}

// ---------------------------------------------------------------------------
// 11102 负缓存新默认 TTL（5m 起、封顶 30m）与 Hits 持久化
// ---------------------------------------------------------------------------

// TestBlockModelBackoffDefaultTTL 11102 退避序列：5m → 10m → 20m → 30m 封顶，
// Hits 逐次累加（对 6h/24h 旧口径的预期行为变更）。
func TestBlockModelBackoffDefaultTTL(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	want := []time.Duration{
		5 * time.Minute,  // hits=1: shift=0 → 5m
		10 * time.Minute, // hits=2: shift=1 → 10m
		20 * time.Minute, // hits=3: shift=2 → 20m
		30 * time.Minute, // hits=4: shift=3 → 40m，封顶 30m
		30 * time.Minute, // hits=5: shift=4 → 80m，封顶 30m
	}
	for i, w := range want {
		before := time.Now()
		p.BlockModelBackoff("u1", "glm-5.3", "11102 model not found")
		p.mu.RLock()
		mc, ok := p.byUID["u1"].modelCooldowns["glm-5.3"]
		p.mu.RUnlock()
		if !ok {
			t.Fatalf("第 %d 次命中后缺少 modelCooldowns 条目", i+1)
		}
		if mc.Hits != i+1 {
			t.Errorf("第 %d 次命中 Hits=%d want %d", i+1, mc.Hits, i+1)
		}
		ttl := mc.Until.Sub(before)
		if ttl < w || ttl > w+time.Second {
			t.Errorf("第 %d 次命中 TTL=%v want ≈%v", i+1, ttl, w)
		}
	}
}

// TestModelCooldownHitsPersist 11102 的 Hits 跨 state.json 往返保留：重启后
// 继续沿原有退避进度（hits=3 → 下次 hits=4 封顶 30m），不退化为 5m 基数。
func TestModelCooldownHitsPersist(t *testing.T) {
	dir := t.TempDir()
	fp := dir + "/state.json"
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	for i := 0; i < 3; i++ {
		p.BlockModelBackoff("u1", "glm-5.3", "11102 model not found")
	}
	p.Flush()
	raw, err := os.ReadFile(fp)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"hits": 3`) {
		t.Errorf("state.json 应持久化 hits=3: %s", raw)
	}

	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	p2.mu.RLock()
	mc, ok := p2.byUID["u1"].modelCooldowns["glm-5.3"]
	p2.mu.RUnlock()
	if !ok || mc.Hits != 3 {
		t.Fatalf("重载后 modelCooldowns[glm-5.3]=%+v ok=%v，want Hits=3", mc, ok)
	}
	before := time.Now()
	p2.BlockModelBackoff("u1", "glm-5.3", "11102 model not found")
	p2.mu.RLock()
	mc = p2.byUID["u1"].modelCooldowns["glm-5.3"]
	p2.mu.RUnlock()
	if mc.Hits != 4 {
		t.Errorf("重启后首次命中 Hits=%d want 4（续接旧进度）", mc.Hits)
	}
	if ttl := mc.Until.Sub(before); ttl < 30*time.Minute || ttl > 30*time.Minute+time.Second {
		t.Errorf("重启后 hits=4 的 TTL=%v want 30m 封顶", ttl)
	}
}

// TestModelCooldownHitsCompatOldState 旧 state.json 无 hits 字段：反序列化为 0，
// 恢复后首次命中 hits++ 从 1 开始（5m 基数），向后兼容不报错。
func TestModelCooldownHitsCompatOldState(t *testing.T) {
	dir := t.TempDir()
	fp := dir + "/state.json"
	until := time.Now().Add(10 * time.Minute).UTC().Format(time.RFC3339Nano)
	old := `{"accounts":{"u1":{"model_cooldowns":{"glm-5.3":{"until":"` + until + `","reason":"11102 model not found"}}}}}`
	if err := os.WriteFile(fp, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.mu.RLock()
	mc, ok := p.byUID["u1"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if !ok || mc.Hits != 0 {
		t.Fatalf("旧文件恢复后 Hits=%d ok=%v，want 0", mc.Hits, ok)
	}
	before := time.Now()
	p.BlockModelBackoff("u1", "glm-5.3", "11102 model not found")
	p.mu.RLock()
	mc = p.byUID["u1"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if mc.Hits != 1 {
		t.Errorf("旧文件兼容：首次命中 Hits=%d want 1", mc.Hits)
	}
	if ttl := mc.Until.Sub(before); ttl < 5*time.Minute || ttl > 5*time.Minute+time.Second {
		t.Errorf("旧文件兼容：首次命中 TTL=%v want 5m", ttl)
	}
}

// ---------------------------------------------------------------------------
// CooldownAuthOnly / SelfHealModelBlocks
// ---------------------------------------------------------------------------

// TestCooldownAuthOnlyKeepsModelCooldowns refresh/保活专用软冷却只写账号级 until，
// 绝不擦除已有的 6004 模型级冷却与 11102 负缓存（与 Pool.Cooldown 的清豁免口径区分）。
func TestCooldownAuthOnlyKeepsModelCooldowns(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.CooldownSoftForModel("u1", time.Minute, time.Now().Add(2*time.Hour), "model-x", "6004 model rate limit")
	p.BlockModelBackoff("u1", "model-y", "11102 model not found")

	p.mu.RLock()
	beforeX, okX := p.byUID["u1"].modelCooldowns["model-x"]
	beforeY, okY := p.byUID["u1"].modelCooldowns["model-y"]
	p.mu.RUnlock()
	if !okX || !okY {
		t.Fatalf("precondition: model cooldowns missing x=%v y=%v", okX, okY)
	}

	p.dirty.Store(false)
	before := time.Now()
	p.CooldownAuthOnly("u1", 10*time.Minute, "12153 session dead")
	p.mu.RLock()
	e := p.byUID["u1"]
	until, kind, reason := e.until, e.coolKind, e.reason
	afterX, stillX := e.modelCooldowns["model-x"]
	afterY, stillY := e.modelCooldowns["model-y"]
	p.mu.RUnlock()

	if d := until.Sub(before); d < 10*time.Minute || d > 10*time.Minute+time.Second {
		t.Errorf("CooldownAuthOnly until 剩余=%v want ≈10m", d)
	}
	if kind != CoolSoft {
		t.Errorf("coolKind=%v want CoolSoft", kind)
	}
	if reason != "12153 session dead" {
		t.Errorf("reason=%q want 12153 session dead", reason)
	}
	if !stillX || !afterX.Until.Equal(beforeX.Until) {
		t.Errorf("model-x 6004 冷却应原封不动: still=%v before=%v after=%v", stillX, beforeX.Until, afterX.Until)
	}
	if !stillY || !afterY.Until.Equal(beforeY.Until) || afterY.Hits != beforeY.Hits {
		t.Errorf("model-y 11102 负缓存应原封不动: still=%v before=%+v after=%+v", stillY, beforeY, afterY)
	}
	if !p.dirty.Load() {
		t.Error("CooldownAuthOnly 应置 dirty")
	}
}

// TestCooldownAuthOnlyDoesNotOverwriteLongerOrHard 保护语义：
//   - 有效 CoolHard 不被 refresh 失败冷却覆盖/降级（保留原 until/kind/reason，不动 dirty）；
//   - 既有更长的有效 CoolSoft 不被缩短；新冷却更长时正常延长并覆盖 reason。
func TestCooldownAuthOnlyDoesNotOverwriteLongerOrHard(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "hard"})
	p.Add(&auth.Auth{UID: "soft"})
	hardUntil := time.Now().Add(20 * time.Hour)
	softUntil := time.Now().Add(40 * time.Minute)
	p.mu.Lock()
	p.byUID["hard"].until = hardUntil
	p.byUID["hard"].coolKind = CoolHard
	p.byUID["hard"].reason = "余额不足"
	p.byUID["soft"].until = softUntil
	p.byUID["soft"].coolKind = CoolSoft
	p.byUID["soft"].reason = "429 rate limit"
	p.mu.Unlock()
	p.dirty.Store(false)

	// 1) 有效 CoolHard：2m refresh 冷却不得覆盖。
	p.CooldownAuthOnly("hard", 2*time.Minute, "refresh fail")
	p.mu.RLock()
	hard := p.byUID["hard"]
	gotHardUntil, gotHardKind, gotHardReason := hard.until, hard.coolKind, hard.reason
	p.mu.RUnlock()
	if !gotHardUntil.Equal(hardUntil) || gotHardKind != CoolHard || gotHardReason != "余额不足" {
		t.Errorf("有效 CoolHard 不应被覆盖: until=%v want %v kind=%v want %v reason=%q",
			gotHardUntil, hardUntil, gotHardKind, CoolHard, gotHardReason)
	}
	if p.dirty.Load() {
		t.Error("保留有效 CoolHard 时不应置 dirty")
	}

	// 2) 剩余 40m 的有效 CoolSoft：2m refresh 冷却不得缩短。
	p.CooldownAuthOnly("soft", 2*time.Minute, "refresh fail")
	p.mu.RLock()
	soft := p.byUID["soft"]
	gotSoftUntil, gotSoftKind, gotSoftReason := soft.until, soft.coolKind, soft.reason
	p.mu.RUnlock()
	if !gotSoftUntil.Equal(softUntil) {
		t.Errorf("既有 40m 冷却不应被缩短: until=%v want %v", gotSoftUntil, softUntil)
	}
	if gotSoftKind != CoolSoft || gotSoftReason != "429 rate limit" {
		t.Errorf("既有冷却 kind/reason 不应被改写: kind=%v reason=%q", gotSoftKind, gotSoftReason)
	}
	if p.dirty.Load() {
		t.Error("保留既有更长冷却时不应置 dirty")
	}

	// 3) 新冷却更长（50m > 40m）：正常延长并更新 reason/dirty。
	before := time.Now()
	p.CooldownAuthOnly("soft", 50*time.Minute, "refresh fail 50m")
	p.mu.RLock()
	soft = p.byUID["soft"]
	gotSoftUntil, gotSoftKind, gotSoftReason = soft.until, soft.coolKind, soft.reason
	p.mu.RUnlock()
	if d := gotSoftUntil.Sub(before); d < 50*time.Minute || d > 50*time.Minute+time.Second {
		t.Errorf("更长的 refresh 冷却应正常延长: 剩余=%v want ≈50m", d)
	}
	if gotSoftKind != CoolSoft || gotSoftReason != "refresh fail 50m" {
		t.Errorf("延长后 kind/reason 应更新: kind=%v reason=%q", gotSoftKind, gotSoftReason)
	}
	if !p.dirty.Load() {
		t.Error("更新更长冷却后应置 dirty")
	}
}

// TestSelfHealModelBlocksOnly11102 自愈清理只删指定域账号的 11102 负缓存：
// 11158（账号类型无权限）、6004 限流、AuditOnly 展示项、disabled/paused 账号、
// 其他模型的条目、另一域的账号都不动；返回清理条数准确，有清理时置 dirty。
func TestSelfHealModelBlocksOnly11102(t *testing.T) {
	auth.SetGlobalEnabled(true)
	t.Cleanup(func() { auth.SetGlobalEnabled(true) })
	p := New("")
	for _, uid := range []string{"cn11102", "cn11158", "cnother", "cn6004", "cnaudit", "cndisabled", "cnpaused"} {
		p.Add(&auth.Auth{UID: uid, Domain: "www.codebuddy.cn"})
	}
	p.Add(&auth.Auth{UID: "g11102", Domain: "www.workbuddy.ai"})

	p.BlockModelBackoff("cn11102", "glm-5.3", "11102 model not found")
	p.BlockModelBackoff("cn11158", "glm-5.3", "11158 model not allowed for account type")
	p.BlockModelBackoff("cnother", "other-model", "11102 model not found")
	p.BlockModelBackoff("g11102", "glm-5.3", "11102 model not found")
	p.CooldownSoftForModel("cn6004", time.Minute, time.Now().Add(time.Hour), "glm-5.3", "6004 model rate limit")
	p.mu.Lock()
	p.byUID["cnaudit"].modelCooldowns = map[string]modelCooldown{
		"glm-5.3": {Until: time.Now().Add(time.Hour), Reason: "11102 audit-only", AuditOnly: true},
	}
	p.mu.Unlock()
	p.Disable("cndisabled", "dead")
	p.Pause("cnpaused")
	p.BlockModelBackoff("cndisabled", "glm-5.3", "11102 model not found")
	p.BlockModelBackoff("cnpaused", "glm-5.3", "11102 model not found")
	p.dirty.Store(false)

	// realm=cn 自愈：只清 cn11102，global 同名模型 11102 不受影响。
	got := p.SelfHealModelBlocks("glm-5.3", "cn", nil)
	if got != 1 {
		t.Fatalf("SelfHealModelBlocks(glm-5.3, cn)=%d want 1", got)
	}
	if !p.dirty.Load() {
		t.Error("清理了条目后 dirty 应为 true")
	}
	if again := p.SelfHealModelBlocks("glm-5.3", "cn", nil); again != 0 {
		t.Errorf("二次调用应返回 0，got %d", again)
	}

	p.mu.RLock()
	_, hasCN11102 := p.byUID["cn11102"].modelCooldowns["glm-5.3"]
	_, hasCN11158 := p.byUID["cn11158"].modelCooldowns["glm-5.3"]
	_, hasOther := p.byUID["cnother"].modelCooldowns["other-model"]
	_, has6004 := p.byUID["cn6004"].modelCooldowns["glm-5.3"]
	audit := p.byUID["cnaudit"].modelCooldowns["glm-5.3"]
	_, hasDisabled := p.byUID["cndisabled"].modelCooldowns["glm-5.3"]
	_, hasPaused := p.byUID["cnpaused"].modelCooldowns["glm-5.3"]
	_, hasGlobal11102 := p.byUID["g11102"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if hasCN11102 {
		t.Error("cn11102 负缓存应已清除")
	}
	if !hasCN11158 {
		t.Error("11158 账号类型无权限不应被自愈清除")
	}
	if !hasOther {
		t.Error("其他模型的 11102 条目不应被清理")
	}
	if !has6004 {
		t.Error("6004 限流冷却不应被自愈清理")
	}
	if !audit.AuditOnly {
		t.Error("AuditOnly 展示项不应被自愈清理")
	}
	if !hasDisabled || !hasPaused {
		t.Errorf("disabled/paused 账号不参与自愈清理: disabled=%v paused=%v", hasDisabled, hasPaused)
	}
	if !hasGlobal11102 {
		t.Error("realm=cn 自愈不得清理 global 账号的同名模型 11102 负缓存")
	}

	// realm=global 自愈只清 global 的 11102；cn 侧的 11158/6004 等保持不动。
	p.dirty.Store(false)
	if got := p.SelfHealModelBlocks("glm-5.3", "global", nil); got != 1 {
		t.Fatalf("SelfHealModelBlocks(glm-5.3, global)=%d want 1", got)
	}
	p.mu.RLock()
	_, hasGlobal11102 = p.byUID["g11102"].modelCooldowns["glm-5.3"]
	_, hasCN11158 = p.byUID["cn11158"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if hasGlobal11102 {
		t.Error("realm=global 自愈应清除 g11102 的 11102 负缓存")
	}
	if !hasCN11158 {
		t.Error("realm=global 自愈不得清理 cn 账号的 11158 条目")
	}

	// realm=="" 表示全池：重新种入 cn/global 的 11102 后一次清完。
	p.BlockModelBackoff("cn11102", "glm-5.3", "11102 model not found")
	p.BlockModelBackoff("g11102", "glm-5.3", "11102 model not found")
	if got := p.SelfHealModelBlocks("glm-5.3", "", nil); got != 2 {
		t.Fatalf("SelfHealModelBlocks(glm-5.3, \"\")=%d want 2", got)
	}
	if n := p.SelfHealModelBlocks("", "cn", nil); n != 0 {
		t.Errorf("空模型名应返回 0，got %d", n)
	}
}

// TestSelfHealModelBlocksRespectsExclude exclude（请求级已尝试集合）中的账号
// 不被清理：避免清掉本请求重选不到（tried）的号，白耗自愈节流且破坏其它并发
// 会话的 11102 负缓存；只有不在 exclude 内的账号被清，返回条数只计后者。
func TestSelfHealModelBlocksRespectsExclude(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "uA"})
	p.Add(&auth.Auth{UID: "uB"})
	p.BlockModelBackoff("uA", "glm-5.3", "11102 model not found")
	p.BlockModelBackoff("uB", "glm-5.3", "11102 model not found")

	p.mu.RLock()
	beforeA, hasBeforeA := p.byUID["uA"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if !hasBeforeA {
		t.Fatal("precondition: uA 的 glm-5.3 11102 负缓存缺失")
	}

	got := p.SelfHealModelBlocks("glm-5.3", "", map[string]bool{"uA": true})
	if got != 1 {
		t.Fatalf("SelfHealModelBlocks(glm-5.3, \"\", exclude={uA})=%d want 1", got)
	}

	p.mu.RLock()
	afterA, hasA := p.byUID["uA"].modelCooldowns["glm-5.3"]
	_, hasB := p.byUID["uB"].modelCooldowns["glm-5.3"]
	p.mu.RUnlock()
	if !hasA || !afterA.Until.Equal(beforeA.Until) || afterA.Hits != beforeA.Hits || afterA.Reason != beforeA.Reason {
		t.Errorf("exclude 内的 uA 11102 不应被清: has=%v before=%+v after=%+v", hasA, beforeA, afterA)
	}
	if hasB {
		t.Error("不在 exclude 内的 uB 11102 应被清除")
	}
}
