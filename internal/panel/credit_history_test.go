package panel

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/credithist"
	"github.com/linguo2625469/workbuddy2api-panel/internal/pool"
)

// creditPanel 构造带积分账本与一个具名账号的面板（鉴权走 test-key）。
func creditPanel(t *testing.T, ledger *credithist.Ledger) *Panel {
	t.Helper()
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", Nickname: "小明"})
	return New(Config{Version: "test", APIKey: "test-key", Pool: p, CreditHistory: ledger})
}

func creditGet(t *testing.T, p *Panel, query string) (int, string) {
	t.Helper()
	req := httptest.NewRequest("GET", "/panel/api/credit_history"+query, nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	return rr.Code, rr.Body.String()
}

type creditResp struct {
	Entries []struct {
		Time    string `json:"time"`
		UID     string `json:"uid"`
		Account string `json:"account"`
		Delta   int64  `json:"delta"`
		Before  int64  `json:"before"`
		After   int64  `json:"after"`
	} `json:"entries"`
	Limit int `json:"limit"`
}

// 接口形状：新的在前、字段齐全、昵称由池快照填充（账本只存 uid）。
func TestCreditHistoryEndpointShape(t *testing.T) {
	l := credithist.New("", 100)
	l.Observe("u1", 1000) // 基线
	l.Observe("u1", 1100) // +100
	l.Observe("u2", 5)    // 无昵称账号：基线
	l.Observe("u2", 25)   // +20（晚于 u1）

	code, body := creditGet(t, creditPanel(t, l), "?limit=10")
	if code != 200 {
		t.Fatalf("GET credit_history -> %d %s", code, body)
	}
	var out creditResp
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("响应不是合法 JSON: %v\n%s", err, body)
	}
	if out.Limit != 10 {
		t.Fatalf("limit 应回显 10，得到 %d", out.Limit)
	}
	if len(out.Entries) != 2 {
		t.Fatalf("应有 2 条流水（基线不记），得到 %d: %s", len(out.Entries), body)
	}
	if out.Entries[0].UID != "u2" || out.Entries[0].Delta != 20 || out.Entries[0].Before != 5 || out.Entries[0].After != 25 {
		t.Fatalf("新的应在前且字段齐全，得到 %+v", out.Entries[0])
	}
	if out.Entries[1].UID != "u1" || out.Entries[1].Delta != 100 || out.Entries[1].Before != 1000 || out.Entries[1].After != 1100 {
		t.Fatalf("u1 流水不符，得到 %+v", out.Entries[1])
	}
	if out.Entries[1].Account != "小明" {
		t.Fatalf("昵称应由池快照填充，得到 %q", out.Entries[1].Account)
	}
	if out.Entries[0].Account != "" {
		t.Fatalf("池内无此账号时应回空串，得到 %q", out.Entries[0].Account)
	}
	if out.Entries[0].Time == "" {
		t.Fatal("time 不应为空")
	}
}

// limit 口径与 requestLogs 一致：默认 200、上限 1000、非法值回落默认。
func TestCreditHistoryLimitClamp(t *testing.T) {
	l := credithist.New("", 100)
	l.Observe("u1", 0)
	for i := int64(1); i <= 5; i++ {
		l.Observe("u1", i*10)
	}
	p := creditPanel(t, l)
	cases := []struct {
		query string
		want  int
	}{
		{"", 200},
		{"?limit=2", 2},
		{"?limit=5000", 1000},
		{"?limit=0", 200},
		{"?limit=abc", 200},
		{"?limit=-3", 200},
	}
	for _, c := range cases {
		code, body := creditGet(t, p, c.query)
		if code != 200 {
			t.Fatalf("credit_history%s -> %d %s", c.query, code, body)
		}
		var out creditResp
		if err := json.Unmarshal([]byte(body), &out); err != nil {
			t.Fatal(err)
		}
		if out.Limit != c.want {
			t.Fatalf("credit_history%s limit=%d want %d", c.query, out.Limit, c.want)
		}
	}
}

// uid 过滤按精确匹配：先全量取回再筛，不会被 limit 截断掉目标账号的流水。
func TestCreditHistoryUIDFilter(t *testing.T) {
	l := credithist.New("", 100)
	l.Observe("u1", 0)
	l.Observe("u2", 0)
	l.Observe("u1", 10)
	l.Observe("u2", 20)
	code, body := creditGet(t, creditPanel(t, l), "?uid=u1&limit=1")
	if code != 200 {
		t.Fatalf("-> %d %s", code, body)
	}
	var out creditResp
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Entries) != 1 || out.Entries[0].UID != "u1" || out.Entries[0].Delta != 10 {
		t.Fatalf("uid 过滤结果不符: %+v", out.Entries)
	}
}

// 空账本必须回 []（而不是 null）：前端把 null 与"接口不可用"混在一起会显示成加载失败。
func TestCreditHistoryEmptyReturnsArray(t *testing.T) {
	code, body := creditGet(t, creditPanel(t, credithist.New("", 100)), "")
	if code != 200 {
		t.Fatalf("-> %d %s", code, body)
	}
	if !strings.Contains(body, `"entries":[]`) {
		t.Fatalf("空结果应为 []，得到 %s", body)
	}
}

// 账本未装配 = 501（与 RequestLog 同语义），不是 500 也不是空列表——
// "功能不可用"与"没有记录"必须在协议层可区分。
func TestCreditHistoryNotConfigured(t *testing.T) {
	p := New(Config{Version: "test", APIKey: "test-key", Pool: pool.New("")})
	code, body := creditGet(t, p, "")
	if code != 501 {
		t.Fatalf("未装配账本应回 501，得到 %d %s", code, body)
	}
	if !strings.Contains(body, "credit history not available") {
		t.Fatalf("501 文案不符: %s", body)
	}
}

// 接口与其他 /panel/api/* 同口径鉴权：不带 key 必须 401。
func TestCreditHistoryRequiresAuth(t *testing.T) {
	p := creditPanel(t, credithist.New("", 100))
	req := httptest.NewRequest("GET", "/panel/api/credit_history", nil)
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	if rr.Code != 401 {
		t.Fatalf("无 key 应回 401，得到 %d", rr.Code)
	}
}

// 单号日消耗上限 API：自定义 / 跟随默认 / 不限三种取值，累计达上限后
// Status 与 overview JSON 都要透出新增字段；非法输入不得改动既有设置。
func TestAccountDailyLimitEndpoint(t *testing.T) {
	pl := pool.New("")
	pl.Add(&auth.Auth{UID: "u-dl-1", Nickname: "限额号"})
	p := New(Config{Version: "test", APIKey: "test-key", Pool: pl})

	call := func(uid, body string) (int, string) {
		t.Helper()
		req := httptest.NewRequest("POST", "/panel/api/accounts/"+uid+"/daily_limit", strings.NewReader(body))
		req.SetPathValue("uid", uid)
		rr := httptest.NewRecorder()
		p.accountDailyLimit(rr, req)
		return rr.Code, rr.Body.String()
	}

	// 自定义上限 120：生效值 = 覆盖原值 = 120。
	code, body := call("u-dl-1", `{"limit":120}`)
	if code != 200 {
		t.Fatalf("设置自定义上限 -> %d %s", code, body)
	}
	var resp struct {
		OK     bool  `json:"ok"`
		Limit  int64 `json:"daily_credit_limit"`
		Custom int64 `json:"daily_credit_limit_custom"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("响应不是合法 JSON: %v\n%s", err, body)
	}
	if !resp.OK || resp.Limit != 120 || resp.Custom != 120 {
		t.Fatalf("自定义上限响应不符: %+v", resp)
	}
	st, ok := pl.Status("u-dl-1")
	if !ok || st.DailyCreditLimitCustom != 120 || st.DailyCreditLimit != 120 {
		t.Fatalf("池状态未生效: ok=%v %+v", ok, st)
	}

	// 记满额度 → 达上限，并在 overview JSON 透出新增字段。
	pl.AddDailyCredit("u-dl-1", 120)
	st, _ = pl.Status("u-dl-1")
	if !st.DailyLimitReached {
		t.Fatalf("累计 120 应达上限: %+v", st)
	}
	if st.DailyCreditToday != 120 {
		t.Fatalf("今日已消耗应为 120，得到 %v", st.DailyCreditToday)
	}
	req := httptest.NewRequest("GET", "/panel/api/overview", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	if rr.Code != 200 {
		t.Fatalf("GET overview -> %d %s", rr.Code, rr.Body.String())
	}
	for _, key := range []string{
		`"daily_credit_today":120`,
		`"daily_credit_limit":120`,
		`"daily_credit_limit_custom":120`,
		`"daily_limit_reached":true`,
		`"daily_credit_defaults":{"cn":400,"global":50}`,
	} {
		if !strings.Contains(rr.Body.String(), key) {
			t.Fatalf("overview 缺字段 %s: %s", key, rr.Body.String())
		}
	}

	// 0 = 跟随全局默认（CN 默认 400）。
	code, body = call("u-dl-1", `{"limit":0}`)
	if code != 200 {
		t.Fatalf("恢复默认 -> %d %s", code, body)
	}
	st, _ = pl.Status("u-dl-1")
	if st.DailyCreditLimitCustom != 0 || st.DailyCreditLimit != 400 {
		t.Fatalf("恢复默认后应 custom=0 limit=400: %+v", st)
	}

	// -1 = 单号不限。
	code, body = call("u-dl-1", `{"limit":-1}`)
	if code != 200 {
		t.Fatalf("关闭日上限 -> %d %s", code, body)
	}
	st, _ = pl.Status("u-dl-1")
	if st.DailyCreditLimitCustom != -1 || st.DailyCreditLimit != 0 {
		t.Fatalf("关闭后应 custom=-1 limit=0: %+v", st)
	}

	// 非法输入 → 400 且不改动已有设置（此时为 -1 不限）。
	for _, bad := range []string{`{"limit":-2}`, `{"limit":2000000}`, `{"limit":"abc"}`, `{}`, `{"limit":null}`} {
		code, body = call("u-dl-1", bad)
		if code != 400 {
			t.Fatalf("非法输入 %s 应回 400，得到 %d %s", bad, code, body)
		}
		if st, _ := pl.Status("u-dl-1"); st.DailyCreditLimitCustom != -1 {
			t.Fatalf("非法输入 %s 不应改动设置，得到 custom=%d", bad, st.DailyCreditLimitCustom)
		}
	}

	// 不存在账号 → 404。
	if code, body = call("no-such-uid", `{"limit":10}`); code != 404 {
		t.Fatalf("不存在账号应回 404，得到 %d %s", code, body)
	}

	// 边界值（P2 补充）：上限 1000000 合法且生效；小数 / 空 body / null /
	// 超上限 → 400；非法输入不得破坏池内已有设置。
	code, body = call("u-dl-1", `{"limit":1000000}`)
	if code != 200 {
		t.Fatalf("上限 1000000 应合法（200），得到 %d %s", code, body)
	}
	st, _ = pl.Status("u-dl-1")
	if st.DailyCreditLimitCustom != 1000000 || st.DailyCreditLimit != 1000000 {
		t.Fatalf("limit=1000000 应生效为 1000000: %+v", st)
	}
	for _, bad := range []string{`{"limit":10.5}`, ``, `null`, `{"limit":1000001}`} {
		code, body = call("u-dl-1", bad)
		if code != 400 {
			t.Fatalf("边界非法输入 %q 应回 400，得到 %d %s", bad, code, body)
		}
		if st, _ := pl.Status("u-dl-1"); st.DailyCreditLimitCustom != 1000000 || st.DailyCreditLimit != 1000000 {
			t.Fatalf("非法输入 %q 不应破坏池内设置: %+v", bad, st)
		}
	}

	// 完整 HTTP mux 鉴权：不带 Authorization 的写请求必须 401（与其他
	// /panel/api/* 接口同口径；p 已配 APIKey，走 ServeHTTP 路由）。
	req2 := httptest.NewRequest("POST", "/panel/api/accounts/u-dl-1/daily_limit", strings.NewReader(`{"limit":10}`))
	rr2 := httptest.NewRecorder()
	p.ServeHTTP(rr2, req2)
	if rr2.Code != 401 {
		t.Fatalf("不带 Authorization 应回 401，得到 %d %s", rr2.Code, rr2.Body.String())
	}
}
