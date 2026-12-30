// checkin_status_test.go 钉住「今日已签到」观测：NoteCheckinDone 标记当日，
// statusOf 输出 CheckinDone（跨零点自然过期），持久化往返不丢。
package pool

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
)

func TestNoteCheckinDoneMarksToday(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	if st, _ := p.Status("u1"); st.CheckinDone {
		t.Fatal("未签到账号不应显示已签")
	}
	p.NoteCheckinDone("u1")
	st, ok := p.Status("u1")
	if !ok || !st.CheckinDone {
		t.Fatalf("u1 标记后应显示已签: %+v ok=%v", st, ok)
	}
	if st, _ := p.Status("u2"); st.CheckinDone {
		t.Fatal("u2 未标记，不应显示已签")
	}
	// 未知 uid 不 panic、不影响其他账号。
	p.NoteCheckinDone("no-such-uid")
}

func TestCheckinDonePersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteCheckinDone("u1")
	p.Flush()
	raw, err := os.ReadFile(fp)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"last_checkin_day"`) {
		t.Fatalf("state.json 缺少 last_checkin_day:\n%s", raw)
	}
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if st, _ := p2.Status("u1"); !st.CheckinDone {
		t.Fatal("重启后当日已签状态丢失")
	}
}

func TestCheckinDoneExpiredYesterday(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteCheckinDone("u1")
	p.Flush()
	raw, err := os.ReadFile(fp)
	if err != nil {
		t.Fatal(err)
	}
	today := checkinDayString(time.Now())
	todayT, err := time.ParseInLocation("2006-01-02", today, checkinDayZone)
	if err != nil {
		t.Fatal(err)
	}
	yesterday := todayT.AddDate(0, 0, -1).Format("2006-01-02")
	raw = []byte(strings.Replace(string(raw), today, yesterday, 1))
	if err := os.WriteFile(fp, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if st, _ := p2.Status("u1"); st.CheckinDone {
		t.Fatal("昨日签到记录不应显示为今日已签")
	}
}

// TestNoteCheckinDoneUsesBeijingDayBoundary 签到日界固定北京时间（UTC+8），
// 不随服务器本地时区（这里临时设为 UTC）变化；NoteCheckinDoneOn 只允许日期向前推进。
func TestNoteCheckinDoneUsesBeijingDayBoundary(t *testing.T) {
	origLocal := time.Local
	time.Local = time.FixedZone("UTC", 0)
	t.Cleanup(func() { time.Local = origLocal })

	// 固定瞬间：UTC 2026-12-30 16:30 = 北京 2026-12-31 00:30，日界必须按北京时间。
	utcInstant := time.Date(2026, 12, 30, 16, 30, 0, 0, time.UTC)
	if got := checkinDayString(utcInstant); got != "2026-12-31" {
		t.Fatalf("checkinDayString=%q want 2026-12-31 (北京时间日界)", got)
	}

	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteCheckinDone("u1")
	wantToday := time.Now().In(time.FixedZone("CST", 8*3600)).Format("2006-01-02")
	p.mu.RLock()
	gotDay := p.byUID["u1"].lastCheckinDay
	p.mu.RUnlock()
	if gotDay != wantToday {
		t.Fatalf("lastCheckinDay=%q want 北京时间今日 %q", gotDay, wantToday)
	}
	if st, _ := p.Status("u1"); !st.CheckinDone {
		t.Fatal("NoteCheckinDone 后 CheckinDone 应为 true（北京时间日界，time.Local=UTC）")
	}

	// NoteCheckinDoneOn：写昨天后再写今天、再写昨天不会回退；空日期忽略。
	p2 := New("")
	p2.Add(&auth.Auth{UID: "u1"})
	day := func(offset int) string {
		tm, err := time.ParseInLocation("2006-01-02", "2026-12-30", checkinDayZone)
		if err != nil {
			t.Fatal(err)
		}
		return tm.AddDate(0, 0, offset).Format("2006-01-02")
	}
	lastDay := func() string {
		p2.mu.RLock()
		defer p2.mu.RUnlock()
		return p2.byUID["u1"].lastCheckinDay
	}
	p2.NoteCheckinDoneOn("u1", day(-1))
	if got := lastDay(); got != day(-1) {
		t.Fatalf("首次写入昨天: got %q want %q", got, day(-1))
	}
	p2.NoteCheckinDoneOn("u1", day(0))
	if got := lastDay(); got != day(0) {
		t.Fatalf("写今天应覆盖昨天: got %q want %q", got, day(0))
	}
	p2.NoteCheckinDoneOn("u1", day(-1))
	if got := lastDay(); got != day(0) {
		t.Fatalf("再写昨天不得回退: got %q want %q", got, day(0))
	}
	p2.NoteCheckinDoneOn("u1", day(0))
	if got := lastDay(); got != day(0) {
		t.Fatalf("重复写今天应保持不变: got %q", got)
	}
	p2.NoteCheckinDoneOn("u1", "")
	if got := lastDay(); got != day(0) {
		t.Fatalf("空日期应忽略: got %q", got)
	}
}

// TestSetNicknamePersists（issue #94）：昵称更新写入 auths 文件并往返无损；
// 未变化不写盘；空昵称/未知 uid 拒绝。
func TestSetNicknamePersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "workbuddy-u1.json")
	a := &auth.Auth{UID: "u1", Nickname: "旧名字", AccessToken: "at", FilePath: fp}
	p := New("")
	p.Add(a)
	if !p.SetNickname("u1", "新名字") {
		t.Fatal("昵称变化应返回 true")
	}
	reloaded, err := auth.Parse(mustRead(t, fp))
	if err != nil || reloaded.Nickname != "新名字" {
		t.Fatalf("回写后昵称=%q err=%v, want 新名字", reloaded.Nickname, err)
	}
	if p.SetNickname("u1", "新名字") {
		t.Fatal("未变化不应再写盘")
	}
	if p.SetNickname("u1", "") || p.SetNickname("no-such", "x") {
		t.Fatal("空昵称/未知 uid 应拒绝")
	}
	st, _ := p.Status("u1")
	if st.Nickname != "新名字" {
		t.Fatalf("Status 昵称=%q, want 新名字", st.Nickname)
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
