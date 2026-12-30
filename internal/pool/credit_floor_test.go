// 积分保底（credit floor）：账号余额低于 floor 时，对实测收费模型（tier 2）
// 不再参与选号——防止收费请求把余额打穿、连免费模型都 402 冷却到次日签到。
// tier 0（免费）与 tier 1（无观测）不受影响：保底保的是「还有余额可用」，
// 不是「什么都别调」。签到回血（SetCreditsDetailed）后自动恢复。
package pool

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
)

// TestCreditFloorBlocksPaidBelowFloor 触底号被拦在 tier 2 之外：
// 低于 floor 的号即便积分权重再高，也不能对实测收费模型出票。
func TestCreditFloorBlocksPaidBelowFloor(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.Add(&auth.Auth{UID: "poor"})
	p.Add(&auth.Auth{UID: "rich"})

	// poor 触底 + 实测收费；rich 余额充足 + 实测收费。
	p.SetCredits("poor", 30, 0)
	p.SetCredits("rich", 1_000_000, 0)
	p.NoteModelCost("poor", "hy4-preview", 2.9, 1000)
	p.NoteModelCost("rich", "hy4-preview", 5.0, 1000)

	for i := 0; i < 20; i++ {
		a := p.PickExcludingForRealm(nil, "hy4-preview", "")
		if a == nil {
			t.Fatalf("第 %d 次选号返回 nil，want rich（触底号被 floor 拦截，rich 应承接）", i)
		}
		if a.UID == "poor" {
			t.Fatalf("第 %d 次选中 poor（credits=30 < floor=100 且模型实测收费），floor 应拦截", i)
		}
	}
}

// TestCreditFloorAllowsFreeBelowFloor 触底号对免费模型（tier 0）照常可选：
// 保底的目的恰是「留点余额让免费模型还能用」，免费请求 credit=0 不再扣减。
func TestCreditFloorAllowsFreeBelowFloor(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.Add(&auth.Auth{UID: "poor"})
	p.SetCredits("poor", 30, 0)
	p.NoteModelCost("poor", "hy4-preview", 0, 1000) // 实测免费

	a := p.PickExcludingForRealm(nil, "hy4-preview", "")
	if a == nil {
		t.Fatal("触底号对免费模型应照常可选，got nil")
	}
	if a.UID != "poor" {
		t.Fatalf("选中 %v，want poor（免费模型不受 floor 限制）", a.UID)
	}
}

// TestCreditFloorAllowsUnknownBelowFloor 触底号对无观测模型（tier 1）照常可选：
// 未知模型的实际价格未学，第一笔成功即入账毕业；若 floor 连 tier 1 都拦，
// 账本过期/重启清零后触底号会被永久锁死在「学不回来」的死锁里。
func TestCreditFloorAllowsUnknownBelowFloor(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.Add(&auth.Auth{UID: "poor"})
	p.SetCredits("poor", 30, 0)
	// 无任何 NoteModelCost：hy4-preview 对 poor 是 tier 1。

	a := p.PickExcludingForRealm(nil, "hy4-preview", "")
	if a == nil {
		t.Fatal("触底号对无观测模型应照常可选，got nil")
	}
	if a.UID != "poor" {
		t.Fatalf("选中 %v，want poor（tier 1 不受 floor 限制）", a.UID)
	}
}

// TestCreditFloorAllBelowReturnsNil 全池触底 + 全 tier 2 时选号返回 nil：
// floor 是硬语义，宁可 503 也不放行收费请求打穿保底（放行=回到「烧到 0」现状）。
func TestCreditFloorAllBelowReturnsNil(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.Add(&auth.Auth{UID: "a"})
	p.Add(&auth.Auth{UID: "b"})
	for _, uid := range []string{"a", "b"} {
		p.SetCredits(uid, 10, 0)
		p.NoteModelCost(uid, "hy4-preview", 2.9, 1000)
	}

	if a := p.PickExcludingForRealm(nil, "hy4-preview", ""); a != nil {
		t.Fatalf("全池触底且全 tier 2，want nil，got %v（floor 硬语义：不放行）", a.UID)
	}
}

// TestCreditFloorRecoversAfterCheckin 签到回血后自动恢复：floor 只读当前 credits，
// SetCreditsDetailed 刷回权威余额越过 floor 即刻放行，无需任何复位操作。
func TestCreditFloorRecoversAfterCheckin(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.Add(&auth.Auth{UID: "only"})
	p.SetCredits("only", 30, 0)
	p.NoteModelCost("only", "hy4-preview", 2.9, 1000)

	if a := p.PickExcludingForRealm(nil, "hy4-preview", ""); a != nil {
		t.Fatalf("触底期应被拦，got %v", a.UID)
	}
	// 签到回血：权威余额刷新到 floor 之上。
	p.SetCreditsDetailed("only", 500, 0, 0, time.Time{}, 0)
	a := p.PickExcludingForRealm(nil, "hy4-preview", "")
	if a == nil {
		t.Fatal("回血后（credits=500 ≥ floor=100）应恢复可选，got nil")
	}
	if a.UID != "only" {
		t.Fatalf("选中 %v，want only", a.UID)
	}
}

// TestCreditFloorZeroDisables floor=0（默认）完全关闭：行为与引入前逐字一致。
func TestCreditFloorZeroDisables(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	// 不调用 SetCreditFloor：零值即默认关闭。
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.Add(&auth.Auth{UID: "poor"})
	p.SetCredits("poor", 1, 0)
	p.NoteModelCost("poor", "hy4-preview", 2.9, 1000)

	a := p.PickExcludingForRealm(nil, "hy4-preview", "")
	if a == nil || a.UID != "poor" {
		t.Fatalf("floor=0 应关闭保底（触底收费号照常可选），got %v", a)
	}
}

// TestCreditFloorBoundaryAtFloor credits 恰好等于 floor 时不拦：
// 语义是「低于 floor 才拦」（credits < floor），等于 floor 仍在安全线之上。
func TestCreditFloorBoundaryAtFloor(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.Add(&auth.Auth{UID: "edge"})
	p.NoteModelCost("edge", "hy4-preview", 2.9, 1000)
	// 顺序注意：NoteModelCost 会实扣余额（本地插值），设置边界值必须放在观测之后。
	p.SetCredits("edge", 100, 0)

	a := p.PickExcludingForRealm(nil, "hy4-preview", "")
	if a == nil || a.UID != "edge" {
		t.Fatalf("credits=100 == floor=100 应放行（低于才拦），got %v", a)
	}
}

// TestCreditFloorStickyPathBlocked 粘性路径同样被 floor 约束：
// 触底号即便被会话粘住，对收费模型也不得继续出票（PickByUIDForModel 返回 nil，
// handler 侧解绑换号）。
func TestCreditFloorStickyPathBlocked(t *testing.T) {
	p := New("")
	p.SetCreditFloor(100)
	p.Add(&auth.Auth{UID: "sticky"})
	p.SetCredits("sticky", 30, 0)
	p.NoteModelCost("sticky", "hy4-preview", 2.9, 1000)

	if a := p.PickByUIDForModel("sticky", "hy4-preview"); a != nil {
		t.Fatalf("粘性号触底 + 收费模型应被 floor 拦（want nil），got %v", a.UID)
	}
	// 免费模型不受影响：同一粘性号照常出票。
	p.NoteModelCost("sticky", "free-model", 0, 1000)
	if a := p.PickByUIDForModel("sticky", "free-model"); a == nil {
		t.Fatal("粘性号触底 + 免费模型应照常出票，got nil")
	}
}

// ---------------------------------------------------------------------------
// 目录倍率兜底：堵住「无观测 = 放行」漏洞
// ---------------------------------------------------------------------------

// rates 构造 (realm, 模型) → 上游目录倍率的查表函数（倍率是字符串，如 "1.62"）。
func rates(m map[string]map[string]string) func(realm, model string) string {
	return func(realm, model string) string { return m[realm][model] }
}

// TestCreditFloorBlocksUnobservedPaidModelByCatalogRate 实案回归（kimi-k3-1）：
// 某模型**全池无实测观测**（tier 1）时，仅看本地台账会恒判「放行」——而该模型
// 在上游目录里是明确收费的（x1.62），两笔就能把 100 分的号打穿到 0 并硬冷却
// 到次日 04:00。目录倍率必须堵住这个洞。
//
// 用**单账号**断言而非「多账号看选中谁」：后者会被权重/随机源干扰——即便 floor
// 失效，rich 也可能因为权重高而被选中，测试假绿（实测踩到过）。单账号池里
// 「返回 nil」与「返回 poor」是 floor 生效与否的干净二分。
func TestCreditFloorBlocksUnobservedPaidModelByCatalogRate(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	// 上游目录：kimi-k3-1 = x1.62 收费。
	p.SetModelRateOf(rates(map[string]map[string]string{
		"global": {"kimi-k3-1": "1.62"},
	}))

	g := &auth.Auth{UID: "poor"}
	auth.BackfillRealmFor(g, "global")
	p.Add(g)
	p.SetCredits("poor", 30, 0) // 触底
	// 刻意**不**调 NoteModelCost：无实测观测（实案形态）。

	if a := p.PickExcludingForRealm(nil, "kimi-k3-1", "global"); a != nil {
		t.Fatalf("触底号应被目录倍率 x1.62 拦住（无观测不得等同放行），got %v", a)
	}

	// 对照：回血越过 floor 即恢复可选（证明拦截确实由 floor 触发，而非模型被禁）。
	p.SetCredits("poor", 500, 0)
	if a := p.PickExcludingForRealm(nil, "kimi-k3-1", "global"); a == nil {
		t.Fatal("回血越过 floor 后应恢复可选，got nil")
	}
}

// TestCreditFloorUnobservedFreeModelStillAllowed 目录判免费的无观测模型照常放行：
// 兜底只拦收费，不得把「没学过」一刀切禁掉（否则新上的免费模型没人接）。
func TestCreditFloorUnobservedFreeModelStillAllowed(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.SetModelRateOf(rates(map[string]map[string]string{
		"global": {"new-free": "0.00"},
	}))

	g := &auth.Auth{UID: "poor"}
	auth.BackfillRealmFor(g, "global")
	p.Add(g)
	p.SetCredits("poor", 30, 0)

	a := p.PickExcludingForRealm(nil, "new-free", "global")
	if a == nil || a.UID != "poor" {
		t.Fatalf("目录倍率 x0.00 的免费模型应放行触底号，got %v", a)
	}
}

// TestCreditFloorUnknownRateStillAllowed 目录未覆盖该模型（倍率未知）→ 放行。
// 有意保守：目录未覆盖的多为内部/别名模型，拦了会让号永久失联。
func TestCreditFloorUnknownRateStillAllowed(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.SetModelRateOf(rates(map[string]map[string]string{
		"global": {"known-paid": "3.31"}, // 目录里没有 unknown-model
	}))

	g := &auth.Auth{UID: "poor"}
	auth.BackfillRealmFor(g, "global")
	p.Add(g)
	p.SetCredits("poor", 30, 0)

	a := p.PickExcludingForRealm(nil, "unknown-model", "global")
	if a == nil || a.UID != "poor" {
		t.Fatalf("目录未覆盖的模型应放行（倍率未知不惩罚），got %v", a)
	}
}

// TestCreditFloorNoRateTableKeepsLegacyBehavior 未注入倍率表（nil）时退化为
// 仅本地台账判定——零回归：老部署/未装配场景下行为与引入前一致。
func TestCreditFloorNoRateTableKeepsLegacyBehavior(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	// 不调 SetModelRateOf。

	p.Add(&auth.Auth{UID: "poor"})
	p.SetCredits("poor", 30, 0)

	a := p.PickExcludingForRealm(nil, "unobserved", "")
	if a == nil || a.UID != "poor" {
		t.Fatalf("未注入倍率表时应退化为放行（零回归），got %v", a)
	}
}

// TestCreditFloorLocalLedgerFreeBeatsCatalogPaid 本地实测优先于目录：某号实测该
// 模型免费（限免/夜间优惠），目录牌价收费时以实测为准——实测是更强的证据。
func TestCreditFloorLocalLedgerFreeBeatsCatalogPaid(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	p.SetModelRateOf(rates(map[string]map[string]string{
		"global": {"hy4-preview-f": "0.29"}, // 目录牌价收费
	}))

	g := &auth.Auth{UID: "poor"}
	auth.BackfillRealmFor(g, "global")
	p.Add(g)
	p.SetCredits("poor", 30, 0)
	p.NoteModelCost("poor", "hy4-preview-f", 0, 1000) // 实测免费（限免中）

	a := p.PickExcludingForRealm(nil, "hy4-preview-f", "global")
	if a == nil || a.UID != "poor" {
		t.Fatalf("实测免费应优先于目录牌价收费，got %v", a)
	}
}

// TestCreditFloorBlocksFallbackPath 全冷却兜底路径同样受保底约束。
// 背景：floor 把健康号全拦掉 → cands 为空 → 走
// pickEarliestExpiryLocked 兜底，而兜底原本不看保底 → 触底号被「捞回来」继续接
// 收费模型，表现为同一条 floor WARN 反复刷同一个号（credits=1 < floor=150 仍持续
// 中选）。兜底是最后一道选号路径，保底在它之前挡不住就等于没挡。
func TestCreditFloorBlocksFallbackPath(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(150)
	p.SetModelRateOf(rates(map[string]map[string]string{"global": {"kimi-k3": "1.62"}}))

	poor := &auth.Auth{UID: "poor"}
	auth.BackfillRealmFor(poor, "global")
	p.Add(poor)
	p.SetCredits("poor", 1, 0)
	// 置入软冷却：让 healthy 候选为空，强制走兜底路径。
	p.Cooldown("poor", CoolSoft, 2*time.Minute, "test")

	if a := p.PickExcludingForRealm(nil, "kimi-k3", "global"); a != nil {
		t.Fatalf("兜底路径应受保底约束：触底号 credits=1 < floor=150 不得被捞出，got %v", a)
	}
}

// TestCreditFloorFallbackAllowsFreeModel 兜底路径对**免费**模型照常放行：保底只拦
// 收费，不得让触底号连免费模型也接不到（那等于变相禁用）。
func TestCreditFloorFallbackAllowsFreeModel(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(150)
	p.SetModelRateOf(rates(map[string]map[string]string{"global": {"hy3": "0.00"}}))

	poor := &auth.Auth{UID: "poor"}
	auth.BackfillRealmFor(poor, "global")
	p.Add(poor)
	p.SetCredits("poor", 1, 0)
	// 冷却 10s：落回默认兜底探测窗口（30s）内，兜底路径才能选到它。
	p.Cooldown("poor", CoolSoft, 10*time.Second, "test")

	if a := p.PickExcludingForRealm(nil, "hy3", "global"); a == nil {
		t.Fatal("兜底路径对免费模型应放行触底号，got nil")
	}
}

// TestCreditFloorStickyBlockedByCatalogRate 粘性路径同判据：粘性号触底 + 目录判
// 收费 → PickByUIDForModel 返回 nil，handler 解绑换号（避免钉在打穿的号上）。
func TestCreditFloorStickyBlockedByCatalogRate(t *testing.T) {
	withNoPickGap(t)
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetCreditFloor(100)
	p.SetModelRateOf(rates(map[string]map[string]string{
		"global": {"kimi-k3-1": "1.62"},
	}))

	g := &auth.Auth{UID: "poor"}
	auth.BackfillRealmFor(g, "global")
	p.Add(g)
	p.SetCredits("poor", 30, 0)

	if a := p.PickByUIDForModel("poor", "kimi-k3-1"); a != nil {
		t.Fatalf("粘性号触底且目录判收费应返回 nil（解绑换号），got %v", a)
	}
	// 回血后恢复：越过 floor 即放行。
	p.SetCredits("poor", 500, 0)
	if a := p.PickByUIDForModel("poor", "kimi-k3-1"); a == nil {
		t.Fatal("回血越过 floor 后粘性号应恢复可选，got nil")
	}
}

// ---------------------------------------------------------------------------
// 按账号每日消耗积分上限（dailylimit.go）
// ---------------------------------------------------------------------------

// newDailyLimitPool 构造测试用池：关闭防撞号窗口与成本探索、确定性随机源，
// 并确保 global 域开关开启（缺省）。
func newDailyLimitPool(t *testing.T) *Pool {
	t.Helper()
	withNoPickGap(t)
	auth.SetGlobalEnabled(true)
	t.Cleanup(func() { auth.SetGlobalEnabled(true) })
	p := New("")
	p.SetCostExploreInterval(0)
	p.SetRandomSource(func(n int64) int64 { return 0 })
	return p
}

// addDailyLimitCN 加入一个 CN 账号（Domain 后缀判定 Realm()=="cn"）。
func addDailyLimitCN(p *Pool, uid string) {
	p.Add(&auth.Auth{UID: uid, Domain: "www.codebuddy.cn"})
}

// addDailyLimitGlobal 加入一个 global 账号（Domain 后缀判定 Realm()=="global"）。
func addDailyLimitGlobal(p *Pool, uid string) {
	p.Add(&auth.Auth{UID: uid, Domain: "workbuddy.ai"})
}

func containsDailyLimitUID(uids []string, uid string) bool {
	for _, u := range uids {
		if u == uid {
			return true
		}
	}
	return false
}

// TestDailyLimitDefaultAndRealm 默认上限 CN 400 / global 50；
// 达到上限后 DailyLimitReached=true、PickByUID 返回 nil；Status 字段与 JSON tag 正确。
func TestDailyLimitDefaultAndRealm(t *testing.T) {
	p := newDailyLimitPool(t)
	if cn, global := p.DailyCreditLimits(); cn != 400 || global != 50 {
		t.Fatalf("DailyCreditLimits()=(%d,%d) want (400,50)", cn, global)
	}
	addDailyLimitCN(p, "cn")
	addDailyLimitGlobal(p, "global")

	p.AddDailyCredit("cn", 399)
	st, ok := p.Status("cn")
	if !ok {
		t.Fatal("Status(cn) missing")
	}
	if st.DailyLimitReached || st.DailyCreditLimit != 400 || st.DailyCreditLimitCustom != 0 || st.DailyCreditToday != 399 {
		t.Fatalf("cn@399 status = %+v，want reached=false limit=400 custom=0 today=399", st)
	}
	if p.PickByUID("cn") == nil {
		t.Fatal("cn 消耗 399 < 400 应可选，got nil")
	}
	// JSON tag 契约（前端另一代理依赖）：daily_credit_limit_custom 无 omitempty，恒存在。
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("marshal status: %v", err)
	}
	for _, want := range []string{`"daily_credit_today":399`, `"daily_credit_limit":400`, `"daily_credit_limit_custom":0`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("Status JSON 缺字段 %s: %s", want, raw)
		}
	}
	p.AddDailyCredit("cn", 1.0)
	st, _ = p.Status("cn")
	if !st.DailyLimitReached || st.DailyCreditToday != 400 {
		t.Fatalf("cn@400 status = %+v，want reached=true today=400", st)
	}
	if !strings.Contains(mustMarshalStatus(t, st), `"daily_limit_reached":true`) {
		t.Errorf("达上限时 JSON 应含 daily_limit_reached=true: %s", mustMarshalStatus(t, st))
	}
	if p.PickByUID("cn") != nil {
		t.Fatal("cn 消耗 400 >= 400 应不可选，got non-nil")
	}

	p.AddDailyCredit("global", 49)
	if st, _ := p.Status("global"); st.DailyLimitReached || st.DailyCreditLimit != 50 {
		t.Fatalf("global@49 status = %+v，want reached=false limit=50", st)
	}
	if p.PickByUID("global") == nil {
		t.Fatal("global 消耗 49 < 50 应可选，got nil")
	}
	p.AddDailyCredit("global", 1.0)
	if st, _ := p.Status("global"); !st.DailyLimitReached || st.DailyCreditLimit != 50 {
		t.Fatalf("global@50 status = %+v，want reached=true limit=50", st)
	}
	if p.PickByUID("global") != nil {
		t.Fatal("global 消耗 50 >= 50 应不可选，got non-nil")
	}
}

func mustMarshalStatus(t *testing.T, st Status) string {
	t.Helper()
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("marshal status: %v", err)
	}
	return string(raw)
}

// TestDailyLimitBlocksPickAndFallback 达上限号在普通候选与全冷却兜底（pickEarliestExpiryLocked）
// 均不得被选中：单号池全部选号入口返回 nil。
func TestDailyLimitBlocksPickAndFallback(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "full")
	p.AddDailyCredit("full", 400)

	if a := p.Pick(); a != nil {
		t.Fatalf("Pick() 应返回 nil（仅达上限号），got %v", a.UID)
	}
	if a := p.PickExcludingForModel(nil, "hy4-preview"); a != nil {
		t.Fatalf("PickExcludingForModel 应返回 nil，got %v", a.UID)
	}
	if a := p.PickExcludingForRealm(nil, "hy4-preview", "cn"); a != nil {
		t.Fatalf("PickExcludingForRealm 应返回 nil，got %v", a.UID)
	}
	if a := p.PickExcluding(nil); a != nil {
		t.Fatalf("PickExcluding 应返回 nil，got %v", a.UID)
	}

	// 置入 10s 软冷却（落在默认 30s 兜底探测窗口内）：强制走 pickEarliestExpiryLocked，
	// 证明兜底也不会把达上限号捞回来。
	p.Cooldown("full", CoolSoft, 10*time.Second, "test")
	if a := p.PickExcludingForModel(nil, "hy4-preview"); a != nil {
		t.Fatalf("兜底路径不得捞回达上限号，got %v", a.UID)
	}
	if a := p.Pick(); a != nil {
		t.Fatalf("Pick 兜底路径不得捞回达上限号，got %v", a.UID)
	}
}

// TestDailyLimitSkipsReachedAccountInRotation 两号同域、其一达上限：连续选号全部落在未达上限号。
func TestDailyLimitSkipsReachedAccountInRotation(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "full")
	addDailyLimitCN(p, "ok")
	p.AddDailyCredit("full", 400)

	for i := 0; i < 20; i++ {
		a := p.PickExcludingForModel(nil, "hy4-preview")
		if a == nil || a.UID != "ok" {
			t.Fatalf("第 %d 次选号 = %v，want ok（达上限号必须跳过）", i, a)
		}
	}
	for i := 0; i < 20; i++ {
		a := p.PickExcludingForRealm(nil, "hy4-preview", "cn")
		if a == nil || a.UID != "ok" {
			t.Fatalf("第 %d 次分域选号 = %v，want ok", i, a)
		}
	}
}

// TestDailyLimitBlocksStickyPaths 粘性主路径（PickByUIDForModel）与直取（PickByUID）返回 nil。
func TestDailyLimitBlocksStickyPaths(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "u")
	p.AddDailyCredit("u", 400)
	if p.PickByUIDForModel("u", "hy4-preview") != nil {
		t.Fatal("粘性路径对达上限号应返回 nil")
	}
	if p.PickByUID("u") != nil {
		t.Fatal("PickByUID 对达上限号应返回 nil")
	}
}

// TestDailyLimitExcludedFromAvailabilityLists 各类可用 UID 列表均不含达上限号。
func TestDailyLimitExcludedFromAvailabilityLists(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "full")
	addDailyLimitCN(p, "ok")
	p.AddDailyCredit("full", 400)

	checks := []struct {
		name string
		uids []string
	}{
		{"AvailableUIDs", p.AvailableUIDs()},
		{"AvailableUIDsForModel", p.AvailableUIDsForModel("hy4-preview")},
		{"AvailableUIDsForRealm", p.AvailableUIDsForRealm("cn")},
		{"AvailableUIDsForModelRealm", p.AvailableUIDsForModelRealm("hy4-preview", "cn")},
		{"WeightedAvailableUIDsForModelRealm", p.WeightedAvailableUIDsForModelRealm("hy4-preview", "cn")},
	}
	for _, c := range checks {
		if containsDailyLimitUID(c.uids, "full") {
			t.Errorf("%s 不应包含达上限号 full: %v", c.name, c.uids)
		}
		if !containsDailyLimitUID(c.uids, "ok") {
			t.Errorf("%s 应包含未达上限号 ok: %v", c.name, c.uids)
		}
	}
}

// TestDailyLimitAffectsServableCountsAndModelLockView 达上限号不计入可服务/健康口径，
// countsDetailed 计入 cooling 桶；ModelLockView.Servable 也排除它。
func TestDailyLimitAffectsServableCountsAndModelLockView(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "full")
	p.AddDailyCredit("full", 400)

	if got := p.ServableForModelRealm("hy4-preview", "cn"); got != 0 {
		t.Errorf("ServableForModelRealm = %d，want 0", got)
	}
	if p.ServableForRealm("cn") {
		t.Error("ServableForRealm(cn) = true，want false")
	}
	if p.ServableNow() {
		t.Error("ServableNow() = true，want false")
	}
	if got := p.HealthyCountForRealm("cn"); got != 0 {
		t.Errorf("HealthyCountForRealm(cn) = %d，want 0", got)
	}
	total, healthy, cooling, disabled, paused, _ := p.countsDetailedForRealm("cn")
	if total != 1 || healthy != 0 || cooling != 1 || disabled != 0 || paused != 0 {
		t.Errorf("countsDetailed = total=%d healthy=%d cooling=%d disabled=%d paused=%d，want 1/0/1/0/0", total, healthy, cooling, disabled, paused)
	}

	// ModelLockView：locked 号被模型冷却挡出，full 号被日上限挡出 → Servable=0。
	p2 := newDailyLimitPool(t)
	addDailyLimitCN(p2, "full")
	addDailyLimitCN(p2, "locked")
	p2.AddDailyCredit("full", 400)
	setModelCooldown(p2, "locked", "m-locked", time.Now().Add(time.Hour), "6004 model rate limit", false)
	rows := p2.ModelLockView()
	if len(rows) != 1 {
		t.Fatalf("ModelLockView rows = %d，want 1", len(rows))
	}
	if rows[0].Servable != 0 {
		t.Errorf("ModelLockView Servable = %d，want 0（full 被日上限排除）", rows[0].Servable)
	}
}

// TestDailyLimitSequentialExhaustAdvances 顺序耗尽策略：第 1 个号达上限后选号落到第 2 个号且不卡死。
func TestDailyLimitSequentialExhaustAdvances(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "a")
	addDailyLimitCN(p, "b")
	if err := p.SetScheduling(RegionStrategies{Domestic: SequentialExhaust, International: SequentialExhaust}, RegionAccountOrder{}); err != nil {
		t.Fatal(err)
	}
	if a := p.PickExcludingForRealm(nil, "m", "cn"); a == nil || a.UID != "a" {
		t.Fatalf("首次选号 = %v，want a", a)
	}
	p.AddDailyCredit("a", 400)
	for i := 0; i < 5; i++ {
		a := p.PickExcludingForRealm(nil, "m", "cn")
		if a == nil || a.UID != "b" {
			t.Fatalf("第 %d 次选号 = %v，want b（a 已达日上限）", i, a)
		}
	}
	// a 仍达上限：tried 排除 b 时应返回 nil（不卡死、不选 a）。
	if a := p.PickExcludingForRealm(map[string]bool{"b": true}, "m", "cn"); a != nil {
		t.Fatalf("a 达上限时 tried={b} 应返回 nil，got %v", a.UID)
	}
	// 放宽 a 的上限后即可恢复（cursor 停在 b 也仍可借用 a 承接）。
	if !p.SetDailyCreditLimit("a", -1) {
		t.Fatal("SetDailyCreditLimit(a,-1) = false")
	}
	if a := p.PickExcludingForRealm(map[string]bool{"b": true}, "m", "cn"); a == nil || a.UID != "a" {
		t.Fatalf("a 放宽上限后 tried={b} 应选 a，got %v", a)
	}
}

// TestDailyLimitPerAccountOverride 单号自定义覆盖、不限与恢复跟随默认。
func TestDailyLimitPerAccountOverride(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "u")

	if !p.SetDailyCreditLimit("u", 20) {
		t.Fatal("SetDailyCreditLimit(u,20) = false")
	}
	if p.SetDailyCreditLimit("nope", 10) {
		t.Fatal("不存在 uid 应返回 false")
	}
	if p.SetDailyCreditLimit("u", -2) {
		t.Fatal("非法 limit=-2 应返回 false")
	}
	if st, _ := p.Status("u"); st.DailyCreditLimit != 20 || st.DailyCreditLimitCustom != 20 {
		t.Fatalf("非法设置不应改变原值: %+v", st)
	}
	p.AddDailyCredit("u", 20)
	if st, _ := p.Status("u"); !st.DailyLimitReached || st.DailyCreditLimit != 20 {
		t.Fatalf("限 20 消耗 20 应达上限: %+v", st)
	}
	if p.PickByUID("u") != nil {
		t.Fatal("自定义上限 20 达上限后应不可选")
	}

	// -1 不限：继续消耗 10000 也不达上限、可选。
	if !p.SetDailyCreditLimit("u", -1) {
		t.Fatal("SetDailyCreditLimit(u,-1) = false")
	}
	p.AddDailyCredit("u", 10000)
	if st, _ := p.Status("u"); st.DailyLimitReached || st.DailyCreditLimit != 0 || st.DailyCreditLimitCustom != -1 {
		t.Fatalf("limit=-1 应不限: %+v", st)
	}
	if p.PickByUID("u") == nil {
		t.Fatal("limit=-1 应可选，got nil")
	}

	// 0 恢复跟随默认 400：当前消耗 10020 >= 400 重新达上限。
	if !p.SetDailyCreditLimit("u", 0) {
		t.Fatal("SetDailyCreditLimit(u,0) = false")
	}
	if st, _ := p.Status("u"); !st.DailyLimitReached || st.DailyCreditLimit != 400 || st.DailyCreditLimitCustom != 0 {
		t.Fatalf("limit=0 跟随默认 400 应达上限: %+v", st)
	}
	if p.PickByUID("u") != nil {
		t.Fatal("恢复默认 400 后应重新不可选")
	}
	// 上限低于当前消耗仍拦截；调大越过当前消耗即恢复。
	if !p.SetDailyCreditLimit("u", 500) {
		t.Fatal("SetDailyCreditLimit(u,500) = false")
	}
	if p.PickByUID("u") != nil {
		t.Fatal("limit=500 仍小于已消耗 10020，应继续拦截")
	}
	if !p.SetDailyCreditLimit("u", 20000) {
		t.Fatal("SetDailyCreditLimit(u,20000) = false")
	}
	if p.PickByUID("u") == nil {
		t.Fatal("limit=20000 大于已消耗 10020，应恢复可选")
	}

	// 另一账号：消耗 20 后调大到 500 即恢复可选。
	addDailyLimitCN(p, "v")
	if !p.SetDailyCreditLimit("v", 20) {
		t.Fatal("SetDailyCreditLimit(v,20) = false")
	}
	p.AddDailyCredit("v", 20)
	if p.PickByUID("v") != nil {
		t.Fatal("v 限 20 消耗 20 应不可选")
	}
	if !p.SetDailyCreditLimit("v", 500) {
		t.Fatal("SetDailyCreditLimit(v,500) = false")
	}
	if p.PickByUID("v") == nil {
		t.Fatal("v 上限调到 500 后应恢复可选")
	}
	if st, _ := p.Status("v"); st.DailyLimitReached || st.DailyCreditLimit != 500 {
		t.Fatalf("v 调大上限后 status = %+v", st)
	}
}

// TestDailyLimitCrossDayRecovery 跨北京时间自然日自然恢复：只读判定不改字段，
// 次日（dailyDay != 今天）视为今日消耗 0；再次累计会重置为今天。
func TestDailyLimitCrossDayRecovery(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "u")
	p.AddDailyCredit("u", 400)
	if p.PickByUID("u") != nil {
		t.Fatal("达上限号应不可选")
	}

	yesterday := checkinDayString(time.Now().Add(-24 * time.Hour))
	p.mu.Lock()
	p.byUID["u"].dailyDay = yesterday
	p.mu.Unlock()

	if a := p.PickByUID("u"); a == nil {
		t.Fatal("跨日（dailyDay=昨天）应恢复可选，got nil")
	}
	st, _ := p.Status("u")
	if st.DailyLimitReached || st.DailyCreditToday != 0 {
		t.Fatalf("跨日 status = reached:%v today:%v，want false/0", st.DailyLimitReached, st.DailyCreditToday)
	}
	// RLock 只读路径只比较，不得改写 entry 字段。
	p.mu.RLock()
	day, spent := p.byUID["u"].dailyDay, p.byUID["u"].dailySpent
	p.mu.RUnlock()
	if day != yesterday || spent != 400 {
		t.Fatalf("只读路径不得改写 dailyDay/dailySpent: day=%q spent=%v", day, spent)
	}

	p.AddDailyCredit("u", 1)
	p.mu.RLock()
	day, spent = p.byUID["u"].dailyDay, p.byUID["u"].dailySpent
	p.mu.RUnlock()
	if day != checkinDayString(time.Now()) || spent != 1 {
		t.Fatalf("跨日首次累计应重置为新日: day=%q spent=%v", day, spent)
	}
	if st, _ := p.Status("u"); st.DailyCreditToday != 1 || st.DailyLimitReached {
		t.Fatalf("重置后 status = %+v，want today=1 reached=false", st)
	}
}

// TestDailyLimitNotMisreadByReviveOrReenable 日上限不被 Revive/ReenableIfCredits 误解，
// 且日上限相关写操作不清除既有的 until 冷却字段。
func TestDailyLimitNotMisreadByReviveOrReenable(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "u")
	p.AddDailyCredit("u", 400)

	if !p.Revive("u") {
		t.Fatal("Revive(u) = false")
	}
	if st, _ := p.Status("u"); !st.DailyLimitReached {
		t.Fatalf("Revive 后 DailyLimitReached 应仍为 true: %+v", st)
	}
	if p.PickByUID("u") != nil {
		t.Fatal("Revive 后达上限号仍应不可选")
	}
	p.ReenableIfCredits("u", 5000, 9000)
	if st, _ := p.Status("u"); !st.DailyLimitReached {
		t.Fatalf("ReenableIfCredits 后 DailyLimitReached 应仍为 true: %+v", st)
	}
	if p.PickByUID("u") != nil {
		t.Fatal("ReenableIfCredits 后达上限号仍应不可选")
	}

	// 既有冷却不被 AddDailyCredit / SetDailyCreditLimit 清除。
	addDailyLimitCN(p, "c")
	p.Cooldown("c", CoolSoft, time.Hour, "429 test")
	before := coolUntilOf(t, p, "c")
	p.AddDailyCredit("c", 400)
	p.AddDailyCredit("c", 5)
	p.SetDailyCreditLimit("c", 1000)
	p.mu.RLock()
	e := p.byUID["c"]
	until, kind := e.until, e.coolKind
	p.mu.RUnlock()
	if !until.Equal(before) || kind != CoolSoft {
		t.Fatalf("日上限写操作不得改动冷却字段: until=%v(want %v) kind=%v(want %v)", until, before, kind, CoolSoft)
	}
}

// TestDailyLimitGlobalDefaultsHotUpdate 全局默认热更新、0 关闭默认上限与负值钳制。
func TestDailyLimitGlobalDefaultsHotUpdate(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "c")
	addDailyLimitGlobal(p, "g")

	p.SetDailyCreditLimits(100, 10)
	if cn, global := p.DailyCreditLimits(); cn != 100 || global != 10 {
		t.Fatalf("DailyCreditLimits()=(%d,%d) want (100,10)", cn, global)
	}
	p.AddDailyCredit("c", 100)
	p.AddDailyCredit("g", 10)
	if st, _ := p.Status("c"); !st.DailyLimitReached || st.DailyCreditLimit != 100 {
		t.Fatalf("c status = %+v，want reached limit=100", st)
	}
	if st, _ := p.Status("g"); !st.DailyLimitReached || st.DailyCreditLimit != 10 {
		t.Fatalf("g status = %+v，want reached limit=10", st)
	}
	if p.PickByUID("c") != nil || p.PickByUID("g") != nil {
		t.Fatal("达新默认上限的号应不可选")
	}

	p.SetDailyCreditLimits(0, 0)
	if cn, global := p.DailyCreditLimits(); cn != 0 || global != 0 {
		t.Fatalf("DailyCreditLimits()=(%d,%d) want (0,0)", cn, global)
	}
	if st, _ := p.Status("c"); st.DailyLimitReached || st.DailyCreditLimit != 0 {
		t.Fatalf("默认上限关闭后 c status = %+v，want not reached", st)
	}
	if st, _ := p.Status("g"); st.DailyLimitReached || st.DailyCreditLimit != 0 {
		t.Fatalf("默认上限关闭后 g status = %+v，want not reached", st)
	}
	p.AddDailyCredit("c", 5000)
	if p.PickByUID("c") == nil {
		t.Fatal("默认上限 0 时不拦截，消耗 5000 也应可选")
	}
	// 单号自定义仍生效。
	if !p.SetDailyCreditLimit("c", 5) {
		t.Fatal("SetDailyCreditLimit(c,5) = false")
	}
	if st, _ := p.Status("c"); !st.DailyLimitReached {
		t.Fatalf("默认 0 + 单号自定义 5 应仍拦截: %+v", st)
	}
	if p.PickByUID("c") != nil {
		t.Fatal("默认 0 + 单号自定义 5 应不可选")
	}
	p.SetDailyCreditLimits(-5, -1)
	if cn, global := p.DailyCreditLimits(); cn != 0 || global != 0 {
		t.Fatalf("负值应钳为 0: DailyCreditLimits()=(%d,%d)", cn, global)
	}
}

// TestDailyLimitPersistenceRoundTrip 持久化往返：自定义上限与当日消耗落盘恢复；
// 隔日数据不恢复、不触发上限；非法自定义值与昨日状态在加载时清洗。
func TestDailyLimitPersistenceRoundTrip(t *testing.T) {
	stateFp := filepath.Join(t.TempDir(), "state.json")
	p := New(stateFp)
	p.SetCostExploreInterval(0)
	p.Add(&auth.Auth{UID: "u", Domain: "www.codebuddy.cn"})
	if !p.SetDailyCreditLimit("u", 30) {
		t.Fatal("SetDailyCreditLimit(u,30) = false")
	}
	p.AddDailyCredit("u", 12.5)
	p.Flush()
	p.Close()
	p.Close() // 幂等

	p2 := New(stateFp)
	p2.Add(&auth.Auth{UID: "u", Domain: "www.codebuddy.cn"})
	st, ok := p2.Status("u")
	if !ok {
		t.Fatal("reload 后 Status(u) missing")
	}
	if st.DailyCreditLimitCustom != 30 || st.DailyCreditToday != 12.5 || st.DailyCreditLimit != 30 || st.DailyLimitReached {
		t.Fatalf("reload status = %+v，want custom=30 today=12.5 limit=30 reached=false", st)
	}
	if p2.PickByUID("u") == nil {
		t.Fatal("reload 后未达上限应可选")
	}
	p2.Close()

	// 把 state.json 的 daily_day 手改成昨天 → 加载后不恢复今日消耗、不触发上限。
	raw, err := os.ReadFile(stateFp)
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	var sf stateFile
	if err := json.Unmarshal(raw, &sf); err != nil {
		t.Fatalf("unmarshal state: %v", err)
	}
	sa := sf.Accounts["u"]
	sa.DailyDay = checkinDayString(time.Now().Add(-24 * time.Hour))
	sf.Accounts["u"] = sa
	out, err := json.MarshalIndent(sf, "", "  ")
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	if err := os.WriteFile(stateFp, out, 0o600); err != nil {
		t.Fatalf("write state: %v", err)
	}
	p3 := New(stateFp)
	p3.Add(&auth.Auth{UID: "u", Domain: "www.codebuddy.cn"})
	st, _ = p3.Status("u")
	if st.DailyCreditToday != 0 || st.DailyLimitReached || st.DailyCreditLimitCustom != 30 {
		t.Fatalf("昨日 daily_day 加载后 status = %+v，want today=0 reached=false custom=30", st)
	}
	if p3.PickByUID("u") == nil {
		t.Fatal("昨日消耗不恢复，应可选")
	}
	p3.Close()

	// 清洗逻辑：负数自定义值 → 0（跟随默认）；昨日日消耗 → 清零且不触发。
	cleanFile := filepath.Join(t.TempDir(), "state.json")
	sf2 := stateFile{
		Accounts: map[string]stateAccount{
			"bad": {DailyLimitCustom: -5, DailyDay: checkinDayString(time.Now()), DailySpent: 100000},
			"old": {DailyLimitCustom: 2, DailyDay: checkinDayString(time.Now().Add(-24 * time.Hour)), DailySpent: 999999},
		},
	}
	out2, err := json.MarshalIndent(sf2, "", "  ")
	if err != nil {
		t.Fatalf("marshal clean state: %v", err)
	}
	if err := os.WriteFile(cleanFile, out2, 0o600); err != nil {
		t.Fatalf("write clean state: %v", err)
	}
	p4 := New(cleanFile)
	defer p4.Close()
	p4.Add(&auth.Auth{UID: "bad", Domain: "www.codebuddy.cn"})
	p4.Add(&auth.Auth{UID: "old", Domain: "www.codebuddy.cn"})

	stBad, _ := p4.Status("bad")
	if stBad.DailyCreditLimitCustom != 0 || stBad.DailyCreditLimit != 400 || !stBad.DailyLimitReached || stBad.DailyCreditToday != 100000 {
		t.Fatalf("负自定义值应清洗为 0 跟随默认 400: %+v", stBad)
	}
	stOld, _ := p4.Status("old")
	if stOld.DailyCreditToday != 0 || stOld.DailyLimitReached || stOld.DailyCreditLimitCustom != 2 || stOld.DailyCreditLimit != 2 {
		t.Fatalf("昨日消耗不得恢复/触发: %+v", stOld)
	}
	p4.mu.RLock()
	eOld := p4.byUID["old"]
	day, spent := eOld.dailyDay, eOld.dailySpent
	badCustom := p4.byUID["bad"].dailyLimitCustom
	p4.mu.RUnlock()
	if day != "" || spent != 0 {
		t.Fatalf("昨日 dailyDay/dailySpent 应留零值: day=%q spent=%v", day, spent)
	}
	if badCustom != 0 {
		t.Fatalf("负 dailyLimitCustom 应清洗为 0，got %d", badCustom)
	}
}

// TestDailyLimitSurvivesReAddAndRevive 面板重登路径（upsert 新建 auth 同 UID +
// Revive 解冻）不得清掉日消耗积分上限设置与当日已消耗：状态保留由 Pool.Add 的
// 既有条目复用与 Revive 不触碰日上限字段共同保证。
func TestDailyLimitSurvivesReAddAndRevive(t *testing.T) {
	p := newDailyLimitPool(t)
	addDailyLimitCN(p, "u")
	if !p.SetDailyCreditLimit("u", 250) {
		t.Fatal("SetDailyCreditLimit(u,250) = false")
	}
	p.AddDailyCredit("u", 120)

	// 模拟面板重登：同 UID 重新 Add（新 token）+ Revive 解冻。
	p.Add(&auth.Auth{UID: "u", Domain: "www.codebuddy.cn", AccessToken: "new-at", RefreshToken: "new-rt", ExpiresAt: 9999999999})
	if !p.Revive("u") {
		t.Fatal("Revive(u) = false")
	}
	st, ok := p.Status("u")
	if !ok {
		t.Fatal("重登后 Status(u) missing")
	}
	if st.DailyCreditLimitCustom != 250 {
		t.Fatalf("重登后 DailyCreditLimitCustom = %d，want 250（自定义上限不能被清零）", st.DailyCreditLimitCustom)
	}
	if st.DailyCreditToday != 120 {
		t.Fatalf("重登后 DailyCreditToday = %v，want 120（当日已消耗不能被清零）", st.DailyCreditToday)
	}
}
