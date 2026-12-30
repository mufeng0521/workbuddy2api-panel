// checkin_random.go 每日上午随机签到 + 新增个人账号立即尝试。
//
// 背景（2026-12）：取消晚上 21 点整点签到，改为每日北京时间 08:00–09:30
// 每个个人账号独立随机时点签到（参考 CangShui/workbuddy-gateway），09:30–10:00
// 对首次失败补试一次；新增个人账号入池后立即尝试签到一次（不受 08:00 窗口限制）。
//
// 时区固定北京时间（UTC+8），不依赖服务器本地时区；状态落盘 checkin-random.json，
// 重启后同日计划原样恢复（不重摇），跨日自动重建。
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/logfmt"
	"github.com/linguo2625469/workbuddy2api-panel/internal/pool"
	"github.com/linguo2625469/workbuddy2api-panel/internal/upstream"
)

// checkinCST 签到调度固定时区（北京时间 UTC+8），不读服务器本地时区。
var checkinCST = time.FixedZone("CST", 8*3600)

const (
	checkinStatusPending = "pending"
	checkinStatusRunning = "running"
	checkinStatusSuccess = "success"
	checkinStatusFailed  = "failed"

	checkinInterruptedMsg = "上次尝试中断，待重试窗口确认"

	checkinImmediateChannelSize = 256
	checkinCatchupFirstDelay    = 5 * time.Second
	checkinCatchupSpacing       = 30 * time.Second
	// checkinRetryCooldown 失败后到下次自动补试的最小间隔（硬冷却，防 1 秒连打）。
	checkinRetryCooldown = 30 * time.Second
)

// checkinEntry 单账号当日签到计划/结果。
type checkinEntry struct {
	PlanAt           int64  `json:"plan_at"`
	RetryAt          int64  `json:"retry_at"`
	Attempts         int    `json:"attempts"`
	Status           string `json:"status"`
	AddedTried       bool   `json:"added_tried"`
	AddedBalanceOnly bool   `json:"added_balance_only,omitempty"`
	LastAt           int64  `json:"last_at"`
	Message          string `json:"message"`
}

// checkinStateFile checkin-random.json 落盘结构。
type checkinStateFile struct {
	Date       string                   `json:"date"`
	StreakDone bool                     `json:"streak_done"`
	Accounts   map[string]*checkinEntry `json:"accounts"`
}

// randomCheckinScheduler 上午随机签到 + 新增个人号立即尝试调度器。
//
// 并发与去重约定：
//   - mu 保护 date/accounts/inflight/nextCatchup/streakDone 及状态落盘；
//   - inflight 保证同一 uid 同时最多一个 DailyCheckin 请求（随机计划与立即尝试互斥）；
//   - 触发前先把 running/Attempts++/LastAt 落盘，完成后再写结果，进程中断后重载
//     会把 running 改判 failed（Attempts 保持已扣值），不会重复扣次数；
//   - 上游幂等（IsAlreadyCheckin）与本地 Pool.CheckinDone 均视为已签到成功。
type randomCheckinScheduler struct {
	mu sync.Mutex

	date       string
	streakDone bool
	accounts   map[string]*checkinEntry
	inflight   map[string]bool
	// nextCatchup 迟到/重启补签的错峰游标（30s 一个号）。
	nextCatchup time.Time
	loaded      bool
	inited      bool

	immediateCh   chan string
	workerStarted atomic.Bool
	// bgCtx 后台生命周期 ctx（StartRandomCheckin 启动时替换为传入 ctx；
	// 队列满时的阻塞投递 goroutine 用它响应退出）。
	bgCtx context.Context

	// tickEvery 调度 tick 间隔（默认 1s；测试可改短）。
	tickEvery time.Duration
	// staggerStep 同一 tick 触发多个号时第 i 个请求前的错开间隔（默认 2s；测试可置 0）。
	staggerStep time.Duration
	// nowFn 时钟（默认 time.Now；测试可钉住北京时间）。
	nowFn func() time.Time
	// randInt64N 随机源（默认 math/rand/v2.Int64N；测试可确定化窗口边界）。
	randInt64N func(n int64) int64
	// gapFn 立即尝试 worker 号与号之间的间隔（默认随机 3s~8s；测试可置 0）。
	gapFn func(min, max time.Duration) time.Duration
}

func defaultRandomGap(min, max time.Duration) time.Duration {
	if max <= min {
		return min
	}
	return min + time.Duration(rand.Int64N(int64(max-min)+1))
}

// initLocked 初始化默认字段（由 New 调用，必须尚未被共享使用）。
func (r *randomCheckinScheduler) initLocked() {
	r.accounts = make(map[string]*checkinEntry)
	r.inflight = make(map[string]bool)
	r.immediateCh = make(chan string, checkinImmediateChannelSize)
	r.tickEvery = time.Second
	r.staggerStep = 2 * time.Second
	r.nowFn = time.Now
	r.randInt64N = rand.Int64N
	r.gapFn = defaultRandomGap
	r.bgCtx = context.Background()
	r.inited = true
}

// ensureInitLocked 防御性懒初始化（覆盖绕过 New 直接构造 Scheduler 的路径）。
func (r *randomCheckinScheduler) ensureInitLocked() {
	if r.inited {
		return
	}
	if r.accounts == nil {
		r.accounts = make(map[string]*checkinEntry)
	}
	if r.inflight == nil {
		r.inflight = make(map[string]bool)
	}
	if r.immediateCh == nil {
		r.immediateCh = make(chan string, checkinImmediateChannelSize)
	}
	if r.tickEvery <= 0 {
		r.tickEvery = time.Second
	}
	if r.staggerStep == 0 {
		r.staggerStep = 2 * time.Second
	}
	if r.nowFn == nil {
		r.nowFn = time.Now
	}
	if r.randInt64N == nil {
		r.randInt64N = rand.Int64N
	}
	if r.gapFn == nil {
		r.gapFn = defaultRandomGap
	}
	if r.bgCtx == nil {
		r.bgCtx = context.Background()
	}
	r.inited = true
}

func (r *randomCheckinScheduler) now() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

// dateNow 返回调度器当前北京时间自然日（"2006-01-02"）。
func (r *randomCheckinScheduler) dateNow() string {
	return checkinDate(r.now())
}

// checkinDate 北京时间自然日 "2006-01-02"。
func checkinDate(t time.Time) string {
	return t.In(checkinCST).Format("2006-01-02")
}

// checkinDayWindow 返回 day 所在北京日的计划窗口与补试窗口：
// planStart=08:00, planEnd=09:30, retryStart=09:30, retryEnd=10:00。
func checkinDayWindow(day time.Time) (planStart, planEnd, retryStart, retryEnd time.Time) {
	y, m, d := day.In(checkinCST).Date()
	planStart = time.Date(y, m, d, 8, 0, 0, 0, checkinCST)
	planEnd = time.Date(y, m, d, 9, 30, 0, 0, checkinCST)
	retryStart = planEnd
	retryEnd = time.Date(y, m, d, 10, 0, 0, 0, checkinCST)
	return
}

// checkinDayWindowForDate 按北京时间自然日字符串（"2006-01-02"）取窗口。
func checkinDayWindowForDate(day string) (planStart, planEnd, retryStart, retryEnd time.Time, ok bool) {
	t, err := time.ParseInLocation("2006-01-02", day, checkinCST)
	if err != nil {
		return time.Time{}, time.Time{}, time.Time{}, time.Time{}, false
	}
	planStart, planEnd, retryStart, retryEnd = checkinDayWindow(t)
	return planStart, planEnd, retryStart, retryEnd, true
}

// checkinStreakBackstopUnix 当日连登管家硬兜底阈值（北京时间 10:30），
// 防极端卡死账号永远阻塞连登管家。
func checkinStreakBackstopUnix(day time.Time) int64 {
	y, m, d := day.In(checkinCST).Date()
	return time.Date(y, m, d, 10, 30, 0, 0, checkinCST).Unix()
}

// pickUnix 在 [start, end) 内随机取一个整秒 Unix。
func (r *randomCheckinScheduler) pickUnix(start, end time.Time) int64 {
	span := int64(end.Sub(start) / time.Second)
	if span <= 0 {
		return start.Unix()
	}
	rnd := r.randInt64N
	if rnd == nil {
		rnd = rand.Int64N
	}
	n := rnd(span)
	if n < 0 {
		n = 0
	}
	if n >= span {
		n = span - 1
	}
	return start.Unix() + n
}

// seedPlanLocked 为 entry 生成当日随机计划；若计划时点已过（窗口内迟到/窗口后启动），
// 交给 assignCatchupLocked 错峰重排，避免全池齐射。
func (r *randomCheckinScheduler) seedPlanLocked(e *checkinEntry, now time.Time) {
	planStart, planEnd, retryStart, retryEnd := checkinDayWindow(now)
	e.PlanAt = r.pickUnix(planStart, planEnd)
	e.RetryAt = r.pickUnix(retryStart, retryEnd)
	if e.PlanAt <= now.Unix() {
		r.assignCatchupLocked(e, now)
	}
}

// assignCatchupLocked 给已过期的计划分配未来错峰时点：max(now+5s, nextCatchup)，
// 并把游标推进 30s；错峰时点晚于 09:30 时保留该时点执行但 RetryAt 置 0（不再自动补试）。
func (r *randomCheckinScheduler) assignCatchupLocked(e *checkinEntry, now time.Time) {
	slot := now.Add(checkinCatchupFirstDelay)
	if r.nextCatchup.After(slot) {
		slot = r.nextCatchup
	}
	e.PlanAt = slot.Unix()
	r.nextCatchup = slot.Add(checkinCatchupSpacing)
	_, planEnd, _, _ := checkinDayWindow(now)
	if slot.After(planEnd) {
		e.RetryAt = 0
	}
	// 重排后补试时点必须晚于计划时点；否则置 0，失败时由 P1-3 重摇合法 RetryAt。
	if e.RetryAt > 0 && e.RetryAt <= e.PlanAt {
		e.RetryAt = 0
	}
}

func (r *randomCheckinScheduler) newEntryLocked(now time.Time) *checkinEntry {
	e := &checkinEntry{Status: checkinStatusPending}
	r.seedPlanLocked(e, now)
	return e
}

// resetDayLocked 跨日重建内存状态（调用方负责落盘）。
func (r *randomCheckinScheduler) resetDayLocked(today string) {
	r.date = today
	r.streakDone = false
	r.accounts = make(map[string]*checkinEntry)
	r.inflight = make(map[string]bool)
	r.nextCatchup = time.Time{}
}

// loadStateLocked 启动加载状态文件；损坏文件隔离为 .corrupt，旧日期计划丢弃重建。
func (r *randomCheckinScheduler) loadStateLocked(s *Scheduler) {
	if r.loaded {
		return
	}
	r.loaded = true
	now := r.now()
	today := checkinDate(now)
	r.date = today
	r.streakDone = false
	r.accounts = make(map[string]*checkinEntry)
	r.inflight = make(map[string]bool)
	r.nextCatchup = time.Time{}

	path := s.cfg.CheckinStateFile
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("WARN: checkin-random read %s: %v", path, err)
		}
		return
	}
	var doc checkinStateFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		log.Printf("WARN: checkin-random state %s 损坏（%v），按空当日状态重建", path, err)
		r.quarantineFileLocked(path)
		r.persistLocked(s)
		return
	}
	if doc.Date != today {
		// 旧日计划直接丢弃，按今日重建并落盘覆盖。
		r.persistLocked(s)
		return
	}
	changed := false
	for uid, e := range doc.Accounts {
		if e == nil {
			continue
		}
		switch e.Status {
		case checkinStatusRunning:
			e.Status = checkinStatusFailed
			e.Message = checkinInterruptedMsg
			changed = true
		case checkinStatusPending, checkinStatusSuccess, checkinStatusFailed:
		default:
			e.Status = checkinStatusPending
			changed = true
		}
		r.accounts[uid] = e
	}
	r.streakDone = doc.StreakDone
	// 重启后已过期的 pending 计划同样套错峰规则（不重摇未来计划）。
	// 按 (PlanAt, uid) 排序后再分配 nextCatchup，保证同一状态文件每次重启分配顺序一致。
	type overdueEntry struct {
		uid string
		e   *checkinEntry
	}
	var overdue []overdueEntry
	for uid, e := range r.accounts {
		if e.Status == checkinStatusPending && e.PlanAt <= now.Unix() {
			overdue = append(overdue, overdueEntry{uid: uid, e: e})
		}
	}
	sort.Slice(overdue, func(i, j int) bool {
		if overdue[i].e.PlanAt != overdue[j].e.PlanAt {
			return overdue[i].e.PlanAt < overdue[j].e.PlanAt
		}
		return overdue[i].uid < overdue[j].uid
	})
	for _, it := range overdue {
		r.assignCatchupLocked(it.e, now)
		changed = true
	}
	if changed {
		r.persistLocked(s)
	}
}

func (r *randomCheckinScheduler) quarantineFileLocked(path string) {
	corrupt := path + ".corrupt"
	_ = os.Remove(corrupt)
	if err := os.Rename(path, corrupt); err != nil {
		log.Printf("WARN: checkin-random quarantine %s failed: %v", path, err)
		return
	}
	log.Printf("WARN: checkin-random state %s 损坏，已移至 %s", path, corrupt)
}

// persistLocked 原子落盘状态（path 为空时只存内存）；调用方必须持有 r.mu。
func (r *randomCheckinScheduler) persistLocked(s *Scheduler) {
	path := s.cfg.CheckinStateFile
	if path == "" {
		return
	}
	doc := checkinStateFile{
		Date:       r.date,
		StreakDone: r.streakDone,
		Accounts:   make(map[string]*checkinEntry, len(r.accounts)),
	}
	for uid, e := range r.accounts {
		if e == nil {
			continue
		}
		cp := *e
		doc.Accounts[uid] = &cp
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		log.Printf("WARN: checkin-random marshal: %v", err)
		return
	}
	if err := writeCheckinFileAtomic(path, raw, 0o600); err != nil {
		log.Printf("WARN: checkin-random save %s: %v", path, err)
	}
}

// writeCheckinFileAtomic 同目录临时文件 + rename；Windows 覆盖已存在文件偶发失败时
// 先删目标再重试 rename（与项目 SaveAtomic 的原子写语义一致）。
func writeCheckinFileAtomic(path string, data []byte, perm os.FileMode) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, perm); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		if rmErr := os.Remove(path); rmErr == nil || errors.Is(rmErr, os.ErrNotExist) {
			if err2 := os.Rename(tmp, path); err2 == nil {
				return nil
			}
		}
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// run 后台调度主循环（StartRandomCheckin 调用）：无条件运行，热切换由 tick 每轮读取配置。
func (r *randomCheckinScheduler) run(ctx context.Context, s *Scheduler) {
	if s == nil {
		return
	}
	r.mu.Lock()
	r.ensureInitLocked()
	if !r.loaded {
		r.loadStateLocked(s)
	}
	if ctx != nil {
		r.bgCtx = ctx
	}
	interval := r.tickEvery
	r.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	if interval <= 0 {
		interval = time.Second
	}
	defer r.workerStarted.Store(false)

	// 立即尝试 worker 独立串行消费队列，与随机计划互不阻塞。
	go r.runImmediateWorker(ctx, s)

	// 启动即跑一轮：重启后的错峰补签/跨日重建不必等第一个 tick。
	r.tick(ctx, s)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.tick(ctx, s)
		}
	}
}

// runImmediateWorker 串行消费 immediateCh；号与号之间默认随机 3s~8s 间隔防齐射。
func (r *randomCheckinScheduler) runImmediateWorker(ctx context.Context, s *Scheduler) {
	first := true
	for {
		select {
		case <-ctx.Done():
			return
		case uid := <-r.immediateCh:
			if !first {
				if d := r.immediateGap(); d > 0 && !sleepCtx(ctx, d) {
					return
				}
			}
			first = false
			s.processImmediate(ctx, uid)
		}
	}
}

func (r *randomCheckinScheduler) immediateGap() time.Duration {
	fn := r.gapFn
	if fn == nil {
		fn = defaultRandomGap
	}
	return fn(3*time.Second, 8*time.Second)
}

// tick 每轮调度：跨日重建、生成/重排计划、到点触发、失败补试、连登管家收尾。
func (r *randomCheckinScheduler) tick(ctx context.Context, s *Scheduler) {
	if s == nil {
		return
	}
	disabled, randomOn, includeDisabled := s.checkinFlags()
	if disabled {
		return
	}
	poolRef := s.cfg.Pool
	if poolRef == nil {
		return
	}

	now := r.now()
	nowUnix := now.Unix()
	today := checkinDate(now)

	type target struct {
		uid         string
		checkinDone bool
	}
	var targets []target
	if randomOn {
		for _, st := range poolRef.List() {
			if st.Disabled && !includeDisabled {
				continue
			}
			a := poolRef.AuthByUID(st.UID)
			if a == nil || a.RefreshTokenValue() == "" {
				continue
			}
			if a.IsEnterprise() {
				continue
			}
			targets = append(targets, target{uid: st.UID, checkinDone: st.CheckinDone})
		}
	}

	type trigger struct {
		uid    string
		source string
	}
	var triggers []trigger
	var staggerStep time.Duration
	runStreak := false

	r.mu.Lock()
	r.ensureInitLocked()
	if !r.loaded {
		r.loadStateLocked(s)
	}
	changed := false
	if r.date != today {
		r.resetDayLocked(today)
		changed = true
	}

	if randomOn {
		// 1) 确保目标账号都有当日 entry；已手动签到（CheckinDone）的号直接记 success。
		for _, t := range targets {
			e := r.accounts[t.uid]
			if t.checkinDone {
				if e == nil {
					r.accounts[t.uid] = &checkinEntry{Status: checkinStatusSuccess, Message: "今日已签到"}
					changed = true
				} else if e.Status != checkinStatusSuccess {
					e.Status = checkinStatusSuccess
					e.Message = "今日已签到"
					changed = true
				}
				continue
			}
			if e == nil {
				r.accounts[t.uid] = r.newEntryLocked(now)
				changed = true
				continue
			}
			if e.Status == checkinStatusPending && e.PlanAt <= 0 {
				r.seedPlanLocked(e, now)
				changed = true
			}
		}

		// 2) 到点触发 pending / 到补试时点触发 failed（Attempts==1）。
		_, _, _, retryEnd := checkinDayWindow(now)
		retryEndUnix := retryEnd.Unix()
		for _, t := range targets {
			if t.checkinDone {
				continue
			}
			e := r.accounts[t.uid]
			if e == nil || r.inflight[t.uid] {
				continue
			}
			due := false
			switch e.Status {
			case checkinStatusPending:
				due = e.PlanAt > 0 && nowUnix >= e.PlanAt
			case checkinStatusFailed:
				// 硬冷却：距上次尝试开始至少 30 秒，彻底杜绝 1 秒连打。
				due = e.Attempts == 1 && e.RetryAt > 0 && nowUnix >= e.RetryAt && e.RetryAt < retryEndUnix &&
					nowUnix-e.LastAt >= int64(checkinRetryCooldown/time.Second)
			}
			if !due {
				continue
			}
			r.inflight[t.uid] = true
			e.Status = checkinStatusRunning
			e.Attempts++
			e.LastAt = nowUnix
			e.Message = ""
			triggers = append(triggers, trigger{uid: t.uid, source: "planned"})
			changed = true
		}

		// 3) 连登管家：全部目标账号无未来待执行动作且至少一个已签到时触发；
		//    10:30 硬兜底防极端卡死账号永远阻塞连登管家。
		if !r.streakDone && len(targets) > 0 {
			allSettled := true
			anyCheckedIn := false
			for _, t := range targets {
				if t.checkinDone {
					anyCheckedIn = true
				}
				e := r.accounts[t.uid]
				if e == nil {
					allSettled = false
					continue
				}
				if e.Status == checkinStatusSuccess || t.checkinDone {
					anyCheckedIn = true
				}
				// 在途请求（含手动 RunCheckinNow 占用）或 running 状态 → 未落定。
				if r.inflight[t.uid] || e.Status == checkinStatusRunning {
					allSettled = false
					continue
				}
				switch e.Status {
				case checkinStatusSuccess:
					// 已落定且已签到
				case checkinStatusPending:
					// 基于持久化 PlanAt 判断未来待执行动作（重启后同样成立）。
					if e.PlanAt > nowUnix {
						allSettled = false
					}
				case checkinStatusFailed:
					if e.Attempts == 1 && e.RetryAt > 0 && e.RetryAt > nowUnix && e.RetryAt < retryEndUnix {
						allSettled = false
					}
				default:
					allSettled = false
				}
			}
			ready := allSettled && anyCheckedIn
			backstop := nowUnix >= checkinStreakBackstopUnix(now)
			if ready || backstop {
				r.streakDone = true
				changed = true
				runStreak = true
			}
		}
		staggerStep = r.staggerStep
	}
	if changed {
		r.persistLocked(s)
	}
	r.mu.Unlock()

	if runStreak {
		go s.RunStreakBonusNow()
	}
	for i, tr := range triggers {
		delay := time.Duration(i) * staggerStep
		go s.runRandomCheckinAttempt(ctx, tr.uid, today, delay, tr.source)
	}
}

// noteAdded 新增个人账号入池后的立即尝试登记（幂等：同日同号只登记一次）。
func (r *randomCheckinScheduler) noteAdded(s *Scheduler, uid string, a *auth.Auth) {
	if s == nil || a == nil || uid == "" || a.IsEnterprise() {
		return
	}
	// CheckinDisabled 不拦截：禁用的是签到，不是余额刷新/解冻；processImmediate
	// 执行时再检查 CheckinDisabled，禁用时跳过 DailyCheckin 只刷余额。
	disabled, _, includeDisabled := s.checkinFlags()
	if a.RefreshTokenValue() == "" {
		return
	}
	poolRef := s.cfg.Pool
	if poolRef == nil {
		return
	}
	st, ok := poolRef.Status(uid)
	if ok && st.Disabled && !includeDisabled {
		return
	}
	checkinDone := ok && st.CheckinDone

	now := r.now()
	today := checkinDate(now)

	r.mu.Lock()
	r.ensureInitLocked()
	if !r.loaded {
		r.loadStateLocked(s)
	}
	changed := false
	if r.date != today {
		r.resetDayLocked(today)
		changed = true
	}
	e := r.accounts[uid]
	if e == nil {
		e = r.newEntryLocked(now)
		r.accounts[uid] = e
		changed = true
	} else if e.Status == checkinStatusPending && e.PlanAt <= 0 {
		r.seedPlanLocked(e, now)
		changed = true
	}

	if disabled {
		// 禁用期间只刷余额：用独立标记去重，绝不消费 AddedTried（热打开签到后
		// 重新添加仍应触发新增立即签到）。
		if e.AddedBalanceOnly {
			if changed {
				r.persistLocked(s)
			}
			r.mu.Unlock()
			return
		}
		e.AddedBalanceOnly = true
		e.LastAt = now.Unix()
	} else {
		if e.Status == checkinStatusSuccess || checkinDone {
			if e.Status != checkinStatusSuccess {
				e.Status = checkinStatusSuccess
				e.Message = "今日已签到"
				changed = true
			}
			if changed {
				r.persistLocked(s)
			}
			r.mu.Unlock()
			return
		}
		if e.AddedTried && e.LastAt > 0 && checkinDate(time.Unix(e.LastAt, 0)) == today {
			if changed {
				r.persistLocked(s)
			}
			r.mu.Unlock()
			return
		}
		e.AddedTried = true
		e.AddedBalanceOnly = true // 已触发立即尝试，后续禁用再登记无需额外刷余额
		e.LastAt = now.Unix()
	}
	r.persistLocked(s)
	ch := r.immediateCh
	started := r.workerStarted.Load()
	bgCtx := r.bgCtx
	r.mu.Unlock()
	if bgCtx == nil {
		bgCtx = context.Background()
	}

	if !started || ch == nil {
		// worker 尚未启动（单测直接构造 Scheduler）：兜底直接执行一次，保证 API 语义不丢。
		go s.processImmediate(context.Background(), uid)
		return
	}
	select {
	case ch <- uid:
	default:
		// 队列已满：起 goroutine 阻塞投递（可随后台 ctx 取消），不并发直打上游。
		go func() {
			select {
			case ch <- uid:
			case <-bgCtx.Done():
			}
		}()
	}
}

// processImmediate 执行一次「新增个人账号立即尝试」签到。
// CheckinDisabled 时跳过 DailyCheckin（不改 entry 签到状态、不 NoteCheckinDone），
// 只刷新余额/解冻；企业号永不进入本函数（noteAdded 已过滤）。
func (s *Scheduler) processImmediate(ctx context.Context, uid string) {
	if s == nil || uid == "" {
		return
	}
	r := &s.randomCheckin
	disabled, _, _ := s.checkinFlags()
	poolRef := s.cfg.Pool
	if poolRef == nil {
		return
	}
	st, ok := poolRef.Status(uid)
	checkinDone := ok && st.CheckinDone
	a := poolRef.AuthByUID(uid)
	if a == nil || a.IsEnterprise() {
		return
	}

	now := r.now()
	today := checkinDate(now)

	r.mu.Lock()
	r.ensureInitLocked()
	if !r.loaded {
		r.loadStateLocked(s)
	}
	if r.date != today {
		r.resetDayLocked(today)
		r.persistLocked(s)
	}
	e := r.accounts[uid]
	if e == nil {
		e = r.newEntryLocked(now)
		r.accounts[uid] = e
		r.persistLocked(s)
	}
	if disabled {
		// 签到已禁用：保持 entry 签到状态不动，只做一次余额刷新/解冻（inflight 防并发重复刷）。
		if r.inflight[uid] {
			r.mu.Unlock()
			return
		}
		r.inflight[uid] = true
		r.mu.Unlock()
		s.refreshBalanceAfterCheckin(uid, a)
		r.endAccountCheckin(uid)
		return
	}
	if checkinDone || e.Status == checkinStatusSuccess {
		if e.Status != checkinStatusSuccess {
			e.Status = checkinStatusSuccess
			e.Message = "今日已签到"
			r.persistLocked(s)
		}
		r.mu.Unlock()
		return
	}
	if r.inflight[uid] {
		r.mu.Unlock()
		return
	}
	if a.RefreshTokenValue() == "" {
		e.Status = checkinStatusFailed
		e.Message = "缺少 refresh_token"
		e.LastAt = now.Unix()
		r.persistLocked(s)
		r.mu.Unlock()
		return
	}
	r.inflight[uid] = true
	e.Status = checkinStatusRunning
	e.Attempts++
	e.LastAt = now.Unix()
	e.Message = ""
	e.AddedTried = true
	r.persistLocked(s)
	r.mu.Unlock()

	up := s.cfg.Upstream
	if up == nil {
		r.completeAttempt(s, uid, today, false, "upstream unavailable")
		return
	}
	reqDay := r.dateNow()
	err := up.DailyCheckin(a)
	if err == nil || upstream.IsAlreadyCheckin(err) {
		poolRef.NoteCheckinDoneOn(uid, reqDay)
		msg := "签到成功（新增立即尝试）"
		if err != nil {
			msg = "今天已签到（新增立即尝试，幂等）"
		}
		r.completeAttempt(s, uid, reqDay, true, msg)
		if err == nil {
			log.Printf("checkin %s: 新增个人账号立即签到成功", logfmt.Label(uid, a.Nickname))
		} else {
			log.Printf("checkin %s: 新增个人账号立即签到：今天已签到（幂等）", logfmt.Label(uid, a.Nickname))
		}
	} else {
		log.Printf("checkin %s: 新增个人账号立即签到失败: %v", logfmt.Label(uid, a.Nickname), err)
		r.completeAttempt(s, uid, reqDay, false, err.Error())
	}
	// 成败都刷新一次余额（解冻/快照）；余额查询失败只记 WARN，不影响签到结果。
	s.refreshBalanceAfterCheckin(uid, a)
}

// runRandomCheckinAttempt 随机计划/补试请求执行入口：同 tick 多号按 i*staggerStep 错开。
func (s *Scheduler) runRandomCheckinAttempt(ctx context.Context, uid, day string, delay time.Duration, source string) {
	if delay > 0 && !sleepCtx(ctx, delay) {
		s.randomCheckin.markInterrupted(s, uid, day)
		return
	}
	s.performRandomCheckin(uid, day, source)
}

func (r *randomCheckinScheduler) markInterrupted(s *Scheduler, uid, day string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.date != day {
		return
	}
	if e := r.accounts[uid]; e != nil && e.Status == checkinStatusRunning {
		e.Status = checkinStatusFailed
		e.Message = checkinInterruptedMsg
		r.persistLocked(s)
	}
	delete(r.inflight, uid)
}

// performRandomCheckin 执行一次随机计划/补试签到并写回结果。
// 成败都刷新一次余额；reqDay 在发起 DailyCheckin 前记录，跨零点返回不会污染新一天。
func (s *Scheduler) performRandomCheckin(uid, day, source string) {
	r := &s.randomCheckin
	poolRef := s.cfg.Pool
	up := s.cfg.Upstream
	if poolRef == nil || up == nil {
		r.completeAttempt(s, uid, day, false, "pool/upstream unavailable")
		return
	}
	a := poolRef.AuthByUID(uid)
	if a == nil || a.IsEnterprise() || a.RefreshTokenValue() == "" {
		r.completeAttempt(s, uid, day, false, "账号不可用或缺少 refresh_token")
		return
	}
	reqDay := r.dateNow()
	err := up.DailyCheckin(a)
	if err == nil || upstream.IsAlreadyCheckin(err) {
		poolRef.NoteCheckinDoneOn(uid, reqDay)
		msg := "签到成功"
		if err != nil {
			msg = "今天已签到（幂等）"
		}
		r.completeAttempt(s, uid, reqDay, true, msg)
		if err == nil {
			log.Printf("checkin %s: 签到成功（上午随机）", logfmt.Label(uid, a.Nickname))
		} else {
			log.Printf("checkin %s: 今天已签到（幂等，上午随机）", logfmt.Label(uid, a.Nickname))
		}
	} else {
		log.Printf("checkin %s: %v", logfmt.Label(uid, a.Nickname), err)
		r.completeAttempt(s, uid, reqDay, false, err.Error())
	}
	// 成败都刷新一次余额（解冻/快照）；余额查询失败只记 WARN，不影响签到结果。
	s.refreshBalanceAfterCheckin(uid, a)
}

// completeAttempt 写回一次尝试的结果并释放 inflight；仅当仍是同一北京日才落状态。
// 失败时按 P1-3 重摇合法补试时点：随机模式开启、reqDay 未跨日、Attempts<2 时，
// winStart=max(now+30s, retryStart)，窗口内随机 RetryAt；窗口将尽或不允许则置 0。
func (r *randomCheckinScheduler) completeAttempt(s *Scheduler, uid, day string, success bool, msg string) {
	now := r.now()
	nowUnix := now.Unix()
	_, randomOn, _ := s.checkinFlags()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.date != day {
		return
	}
	if e := r.accounts[uid]; e != nil {
		e.LastAt = nowUnix
		if success {
			e.Status = checkinStatusSuccess
			e.Message = msg
		} else {
			e.Status = checkinStatusFailed
			e.Message = msg
			_, _, retryStart, retryEnd, okWin := checkinDayWindowForDate(day)
			if randomOn && okWin && r.dateNow() == day && e.Attempts < 2 {
				winStart := now.Add(checkinRetryCooldown)
				if winStart.Nanosecond() != 0 {
					// 向上取整到整秒，保证补试至少距本次失败 30 秒。
					winStart = winStart.Truncate(time.Second).Add(time.Second)
				}
				if retryStart.After(winStart) {
					winStart = retryStart
				}
				if winStart.Before(retryEnd) {
					e.RetryAt = r.pickUnix(winStart, retryEnd)
				} else {
					e.RetryAt = 0
				}
			} else {
				e.RetryAt = 0
			}
		}
		r.persistLocked(s)
	}
	delete(r.inflight, uid)
}

// tryBeginAccountCheckin 尝试占用 uid 的签到在途名额（随机计划/立即尝试/手动
// RunCheckinNow 共用同一 inflight 表）：已占用返回 false，调用方应跳过签到。
func (r *randomCheckinScheduler) tryBeginAccountCheckin(uid string) bool {
	if uid == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitLocked()
	if r.inflight == nil {
		r.inflight = make(map[string]bool)
	}
	if r.inflight[uid] {
		return false
	}
	r.inflight[uid] = true
	return true
}

// endAccountCheckin 释放 uid 的签到在途名额。
func (r *randomCheckinScheduler) endAccountCheckin(uid string) {
	r.mu.Lock()
	delete(r.inflight, uid)
	r.mu.Unlock()
}

// markCheckinSuccess 手动 RunCheckinNow 成功后顺手把当日随机 entry 标 success（若存在），
// 减少状态滞后；仅当 reqDay 与当前 r.date 相同且仍是今日时才写，跨零点不误写新一天。
func (r *randomCheckinScheduler) markCheckinSuccess(s *Scheduler, uid, day, msg string) {
	if s == nil || uid == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.date == "" || r.date != day || r.date != r.dateNow() {
		return
	}
	e := r.accounts[uid]
	if e == nil {
		return
	}
	e.Status = checkinStatusSuccess
	e.Message = msg
	e.LastAt = r.now().Unix()
	r.persistLocked(s)
}

// markStreakDoneToday 手动 RunCheckinNow 已完整跑过连登管家后，把今日随机状态里的
// streakDone 置 true 落盘，避免随机模式当天再重复跑一次；r.date 非今日则忽略。
func (r *randomCheckinScheduler) markStreakDoneToday(s *Scheduler) {
	if s == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.date == "" || r.date != r.dateNow() {
		return
	}
	if r.streakDone {
		return
	}
	r.streakDone = true
	r.persistLocked(s)
}

// refreshBalanceAfterCheckin 签到后刷新一次余额快照（解冻/展示同 RunCheckinNow 口径）。
// 余额查询失败只记 WARN 日志，不影响签到结果。
func (s *Scheduler) refreshBalanceAfterCheckin(uid string, a *auth.Auth) {
	if s.cfg.Upstream == nil || s.cfg.Pool == nil {
		return
	}
	expiringSoon := s.ExpiringSoonWindow()
	remain, total, expiring, earliestAt, earliestRemaining, buckets, err := s.cfg.Upstream.UserResourceSnapshot(a, expiringSoon)
	if err != nil {
		log.Printf("WARN: user-resource %s: %v", logfmt.Label(uid, a.Nickname), err)
		return
	}
	s.cfg.Pool.ReenableIfCredits(uid, remain, total)
	s.cfg.Pool.SetCreditsSnapshot(uid, pool.CreditsSnapshot{
		Remain:            remain,
		Total:             total,
		Expiring:          expiring,
		EarliestAt:        earliestAt,
		EarliestRemaining: earliestRemaining,
		ExpiryBuckets:     poolExpiryBuckets(buckets),
	})
}

// NoteAddedPersonalAccount 在新账号入池后登记「新增个人账号立即尝试签到」。
// uid 为池中账号唯一键；a 为刚入池的凭据（内部判 IsEnterprise 与企业跳过）。
// 幂等：同一自然日内同一账号只登记一次立即尝试。实现见 randomCheckinScheduler。
func (s *Scheduler) NoteAddedPersonalAccount(uid string, a *auth.Auth) {
	if s == nil {
		return
	}
	s.randomCheckin.noteAdded(s, uid, a)
}

// StartRandomCheckin 启动上午随机签到与新增号立即尝试的后台调度循环（独立 goroutine）。
// 无条件启动：是否启用由每轮 tick 读取 CheckinDisabled / CheckinRandomEnabled 决定，
// 便于面板热切换；ctx 与 Run 同一生命周期。
func (s *Scheduler) StartRandomCheckin(ctx context.Context) {
	if s == nil {
		return
	}
	// 第一行即置位，尽量缩短启动窗口内 noteAdded 走兜底直跑的窗口。
	s.randomCheckin.workerStarted.Store(true)
	if ctx == nil {
		ctx = context.Background()
	}
	s.randomCheckin.run(ctx, s)
}
