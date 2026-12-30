// Package scheduler 定时任务：签到 / 活跃上报 / 猫猫旅行 / token keepalive 四类独立排程。
// 签到成功后重新查余额，余额 > 0 的冷却账号自动解冻。
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/logfmt"
	"github.com/linguo2625469/workbuddy2api-panel/internal/pool"
	"github.com/linguo2625469/workbuddy2api-panel/internal/upstream"
)

// Config 调度器依赖。
//
// 任务开关用「禁用」命名而非「启用」：零值 Config 即四类任务都启用（hours 回落默认），
// 与引入开关前的行为逐字一致（老调用方/老测试无需改动）。
type Config struct {
	Pool           *pool.Pool
	Upstream       *upstream.Client
	CheckinHours   []int // 默认 [9, 21]
	TravelHours    []int // 默认 [9,21]：一趟派出 + 一趟领奖闭环
	ActivityHours  []int // 默认 [10]
	KeepaliveHours []int // 默认 [22]
	BlackcatHours  []int // 默认 [23]：夜猫子（23:00–08:00 计数窗口）
	GrowthHours    []int // 默认 [1]：成长任务队列（Sequential 族每日零点解锁一环，
	// 01:00 自动扫描+执行；避开零点整防解锁竞态）

	// ExpiringSoonWindow 快过期积分窗口：签到/余额刷新查余额时，把到期时间
	// <= now+window 的套餐余额标记为"快过期"（pool 据此做最早到期优先，见
	// entry.creditsEarliestExpiry）。<=0 时不做路由门槛；展示仍使用完整逐包数据。
	ExpiringSoonWindow time.Duration

	// CheckinDisabled 显式关闭签到排程（对应 config 的 schedule.checkin_enabled=false）。
	// 禁用后不再有任何签到时点。旅行不再搭签到便车（已剥离为独立排程）。
	CheckinDisabled bool
	// CheckinRandomEnabled 每日上午随机签到开关（schedule.checkin_random_enabled）。
	// true = 每日北京时间 08:00–09:30 每号独立随机签到 + 09:30–10:00 失败补试一次，
	// 整点 checkin_hours 不再排程（避免双跑）；false = 回退 checkin_hours 整点签到。
	// 零值 false 保持旧整点行为（既有测试零改动）；cmd/server 的 config 默认 true。
	CheckinRandomEnabled bool
	// CheckinStateFile 上午随机签到状态文件路径（checkin-random.json）；
	// 空字符串 = 只存内存不落盘（单测用）。
	CheckinStateFile string
	// TravelDisabled 显式关闭猫猫旅行排程（schedule.travel_enabled=false）。
	TravelDisabled bool
	// ActivityDisabled 显式关闭活跃上报排程（schedule.activity_enabled=false）。
	ActivityDisabled bool
	// KeepaliveDisabled 显式关闭 token 保活排程（schedule.keepalive_enabled=false）。
	KeepaliveDisabled bool
	// KeepaliveRefreshWindow 自动排程保活的「临期」刷新窗口（可选）：默认 0 =
	// 不裁剪，每天定时全量滚动刷新 RT（上游 RT 寿命未经实测，不赌 AT 到期前才刷）；
	// 设 >0 才只刷新 ExpiresAt 距现在 <= window（或已过期/到期时间未知）的账号。
	// 手动触发（RunKeepaliveNow）不受限。
	KeepaliveRefreshWindow time.Duration
	// BlackcatDisabled 显式关闭夜猫子排程（schedule.blackcat_enabled=false）。
	BlackcatDisabled bool
	// GrowthDisabled 显式关闭成长任务自动排程（schedule.growth_enabled=false）。
	GrowthDisabled bool

	// IncludeDisabledInTasks 让「保号类」四任务（签到 / 活跃上报 / token 保活 / 余额刷新）
	// 对已禁用（disabled）的账号也执行（schedule.include_disabled_in_tasks）。
	// 缺省 false = 保持「禁用的跳过」既有语义；打开后禁用号照常签到保号，但**仍不参与
	// 选号**——pool.pick 侧的 disabled 过滤与本开关无关。
	IncludeDisabledInTasks bool

	// StrictEnterpriseSessionGate 严格企业会话门控（features.strict_enterprise_session_gate）。
	// 默认 false：enterpriseId 为空的个人号即便 JWT 带 token_source=enterprise_switch 也正常执行
	// 成长/活跃/连登/旅行/夜猫子任务（2026-12-25 线上实测该类 CN 个人号 token 普遍带此 claim，
	// 但个人任务/连登礼包均正常计分）。置 true 恢复 2026-10-12 的旧行为（按 IsEnterpriseSession 跳过）。
	// 真企业号（IsEnterprise()=true，EnterpriseID 非空）无论此开关如何始终跳过。
	StrictEnterpriseSessionGate bool

	// GrowthHook 成长任务队列执行回调（panel.RunGrowthQueueOnce：扫描全部账号
	// 待办并执行，与面板「执行全部待办」按钮同管线）。调度器只管时点不管实现——
	// panel 在 scheduler 之后构造，用 SetGrowthHook 事后挂载；nil 时到点跳过。
	GrowthHook func()

	// TaskSweepHook 任务补领清扫回调（panel.RunTaskSweepOnce：把「已达标未领」
	// 的任务奖励领掉，不跑任何行为链路）。与 GrowthHook 同款延迟挂载；nil 时
	// ticker 到点跳过。见 issue #174：成长队列与「一键完成」都不负责这条补领链路。
	TaskSweepHook func()
}

// Scheduler 调度器。
type Scheduler struct {
	cfg Config

	// mu/adoptTried 领养当日失败记录：uid → 自然日（CST）。门槛未达的账号当日不再重试，
	// 避免同日多趟对上游重试轰炸；进程重启即清零（无需持久化）。
	mu         sync.Mutex
	adoptTried map[string]string

	// keepaliveMu 防重入：自动排程 TryLock 失败跳过本轮（避免与手动/上一轮叠加），
	// 手动 RunKeepaliveNow 阻塞等待当前轮结束后再跑（不丢操作、不并发叠加）。
	keepaliveMu sync.Mutex

	// streakMu 串行化连登管家（RunStreakBonusNow）：手动/随机调度/配置重载可能并发触发，
	// 防止同时兑换/抽奖/用补签卡造成重复扣减。
	streakMu sync.Mutex

	// keepaliveGapFn / keepaliveManualGapFn 保活账号间间隔（实例字段，测试可置 0）：
	// 自动排程默认 2s~5s 随机抖动，手动触发默认 300ms 温和间隔。
	keepaliveGapFn       func() time.Duration
	keepaliveManualGapFn func() time.Duration

	// schedMu 保护排程参数（时点/开关）；Reconfigure 可在运行期热改（面板保存配置时调用）。
	// rearmSchedule/rearmBalance/rearmSweep 是「排程已变，立即重算」通知：Run 与
	// 各周期循环各自消费，分别用独立 channel（同 channel 被多个 select 消费会丢信号）。
	schedMu       sync.Mutex
	rearmSchedule chan struct{}
	rearmBalance  chan struct{}
	rearmSweep    chan struct{}

	// balanceInterval 余额刷新间隔（纳秒，0=暂停）。atomic 读写：执行循环每轮读当前值，
	// SetBalanceInterval 可任意时刻热改（面板保存配置）。
	balanceInterval atomic.Int64

	// sweepInterval 任务补领清扫间隔（纳秒，0=暂停）。语义同 balanceInterval：
	// SetTaskSweepInterval 可热改（面板保存配置后下一轮生效）。
	sweepInterval atomic.Int64

	// lastBalanceRefresh 最近一次后台余额刷新的完成时刻（Unix 纳秒，0=尚未跑过）。
	// 供面板「到期提醒」标注数据年龄：卡片展示的是这份快照，必须让年龄可读，
	// 否则界面 5 秒轮询会让人误以为数据也是 5 秒级新鲜。
	lastBalanceRefresh atomic.Int64

	// randomCheckin 上午随机签到 + 新增个人号立即尝试调度器（StartRandomCheckin 启动，
	// 与 Run 的整点排程解耦；见 checkin_random.go）。
	randomCheckin randomCheckinScheduler
}

// New 构建。
func New(cfg Config) *Scheduler {
	if len(cfg.CheckinHours) == 0 {
		cfg.CheckinHours = []int{9, 21}
	}
	if len(cfg.TravelHours) == 0 {
		cfg.TravelHours = []int{9, 21}
	}
	if len(cfg.ActivityHours) == 0 {
		cfg.ActivityHours = []int{10}
	}
	if len(cfg.KeepaliveHours) == 0 {
		cfg.KeepaliveHours = []int{22}
	}
	if len(cfg.BlackcatHours) == 0 {
		cfg.BlackcatHours = []int{23}
	}
	s := &Scheduler{
		cfg:                  cfg,
		adoptTried:           make(map[string]string),
		rearmSchedule:        make(chan struct{}, 1),
		rearmBalance:         make(chan struct{}, 1),
		rearmSweep:           make(chan struct{}, 1),
		keepaliveGapFn:       defaultKeepaliveAutoGap,
		keepaliveManualGapFn: func() time.Duration { return keepaliveManualGapDefault },
	}
	s.randomCheckin.initLocked()
	return s
}

// checkinFlags 一次性快照签到相关开关（schedMu 保护）。
func (s *Scheduler) checkinFlags() (disabled, randomOn, includeDisabled bool) {
	s.schedMu.Lock()
	defer s.schedMu.Unlock()
	return s.cfg.CheckinDisabled, s.cfg.CheckinRandomEnabled, s.cfg.IncludeDisabledInTasks
}

// checkinRandomEnabled 只读返回当前上午随机签到开关（热更新安全）。
func (s *Scheduler) checkinRandomEnabled() bool {
	_, randomOn, _ := s.checkinFlags()
	return randomOn
}

// SetCheckinRandomEnabled 热更新上午随机签到开关（面板保存配置时调用）：
// 切换后通知 Run 重排整点槽位（开启时移除 taskCheckin，关闭时恢复）。
func (s *Scheduler) SetCheckinRandomEnabled(v bool) {
	s.schedMu.Lock()
	s.cfg.CheckinRandomEnabled = v
	s.schedMu.Unlock()
	poke(s.rearmSchedule)
}

// TryBeginAccountCheckin 尝试占用账号的签到在途名额（供面板手动签到与随机调度互斥）。
func (s *Scheduler) TryBeginAccountCheckin(uid string) bool {
	if s == nil {
		return false
	}
	return s.randomCheckin.tryBeginAccountCheckin(uid)
}

// EndAccountCheckin 释放账号的签到在途名额。
func (s *Scheduler) EndAccountCheckin(uid string) {
	if s == nil {
		return
	}
	s.randomCheckin.endAccountCheckin(uid)
}

// ExpiringSoonWindow 返回当前快过期路由窗口（读取时与热配置写在 schedMu 下同步）。
func (s *Scheduler) ExpiringSoonWindow() time.Duration {
	s.schedMu.Lock()
	defer s.schedMu.Unlock()
	return s.cfg.ExpiringSoonWindow
}

// SetExpiringSoonWindow 热更新快过期路由窗口。窗口变化时清空池内旧快照，避免在下一轮
// 余额刷新覆盖前，继续用旧窗口得出的最早到期顺序选号。
func (s *Scheduler) SetExpiringSoonWindow(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.schedMu.Lock()
	changed := s.cfg.ExpiringSoonWindow != d
	s.cfg.ExpiringSoonWindow = d
	poolRef := s.cfg.Pool
	s.schedMu.Unlock()
	if changed && poolRef != nil {
		poolRef.ClearExpiringSnapshots()
	}
}

// Reconfigure 热更新排程参数（面板保存配置后调用）：改时点/开关并通知运行中的循环重算。
// 空 hours 视为「未配置」保留原值（与 config.normalize 的回落语义一致）。
// SetGrowthHook 挂载/替换成长任务队列回调（panel 构造晚于 scheduler，事后接线）。
func (s *Scheduler) SetGrowthHook(fn func()) {
	s.schedMu.Lock()
	s.cfg.GrowthHook = fn
	s.schedMu.Unlock()
}

// includeDisabledInTasks 返回保号类任务是否应覆盖禁用账号（配置快照，供循环开头取一次）。
func (s *Scheduler) includeDisabledInTasks() bool {
	s.schedMu.Lock()
	defer s.schedMu.Unlock()
	return s.cfg.IncludeDisabledInTasks
}

// SetIncludeDisabledInTasks 热更新「保号类任务是否覆盖禁用账号」
// （schedule.include_disabled_in_tasks）。
// 用独立 setter 而非并入 Reconfigure：后者已有 12 个位置参数，继续追加会让调用点难以
// 校对；本开关语义独立（只影响账号过滤，不影响时点），单独设值更清晰。
func (s *Scheduler) SetIncludeDisabledInTasks(v bool) {
	s.schedMu.Lock()
	s.cfg.IncludeDisabledInTasks = v
	s.schedMu.Unlock()
}

// SetStrictEnterpriseSessionGate 热更新严格企业切换会话门控
// （features.strict_enterprise_session_gate）。
func (s *Scheduler) SetStrictEnterpriseSessionGate(v bool) {
	s.schedMu.Lock()
	s.cfg.StrictEnterpriseSessionGate = v
	s.schedMu.Unlock()
}

// StrictEnterpriseSessionGateEnabled 只读返回当前严格企业切换会话门控开关（供面板侧同口径过滤）。
func (s *Scheduler) StrictEnterpriseSessionGateEnabled() bool {
	if s == nil {
		return false
	}
	s.schedMu.Lock()
	defer s.schedMu.Unlock()
	return s.cfg.StrictEnterpriseSessionGate
}

// skipGrowthTaskAccount 成长/行为类任务账号过滤统一入口：
//   - 真企业号（enterpriseId 非空，IsEnterprise()==true）始终跳过（无个人成长体系）；
//   - enterpriseId 为空的个人号默认照常执行（即便 JWT 带 token_source=enterprise_switch）；
//     仅当 StrictEnterpriseSessionGate=true 时才按 IsEnterpriseSession() 额外跳过。
func (s *Scheduler) skipGrowthTaskAccount(a *auth.Auth) bool {
	if a == nil || a.IsEnterprise() {
		return true
	}
	return s.StrictEnterpriseSessionGateEnabled() && a.IsEnterpriseSession()
}

func (s *Scheduler) Reconfigure(checkinHours, travelHours, activityHours, keepaliveHours, blackcatHours, growthHours []int,
	checkinDisabled, travelDisabled, activityDisabled, keepaliveDisabled, blackcatDisabled, growthDisabled bool) {
	s.schedMu.Lock()
	if len(checkinHours) > 0 {
		s.cfg.CheckinHours = checkinHours
	}
	if len(travelHours) > 0 {
		s.cfg.TravelHours = travelHours
	}
	if len(activityHours) > 0 {
		s.cfg.ActivityHours = activityHours
	}
	if len(keepaliveHours) > 0 {
		s.cfg.KeepaliveHours = keepaliveHours
	}
	if len(blackcatHours) > 0 {
		s.cfg.BlackcatHours = blackcatHours
	}
	if len(growthHours) > 0 {
		s.cfg.GrowthHours = growthHours
	}
	s.cfg.CheckinDisabled = checkinDisabled
	s.cfg.TravelDisabled = travelDisabled
	s.cfg.ActivityDisabled = activityDisabled
	s.cfg.KeepaliveDisabled = keepaliveDisabled
	s.cfg.BlackcatDisabled = blackcatDisabled
	s.cfg.GrowthDisabled = growthDisabled
	s.schedMu.Unlock()
	poke(s.rearmSchedule)
	poke(s.rearmBalance)
}

// poke 非阻塞发一次唤醒信号（已有待处理信号则忽略，语义等价）。
func poke(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// nextFire 返回 now 之后最近的一个整点触发时间；hours 为本地小时（0-23）。
func nextFire(now time.Time, hours []int) time.Time {
	var earliest time.Time
	for _, h := range hours {
		t := time.Date(now.Year(), now.Month(), now.Day(), h, 0, 0, 0, now.Location())
		if !t.After(now) {
			t = t.Add(24 * time.Hour)
		}
		if earliest.IsZero() || t.Before(earliest) {
			earliest = t
		}
	}
	return earliest
}

// taskKind 调度任务类型。
type taskKind int

const (
	taskCheckin taskKind = iota
	taskTravel
	taskActivity
	taskKeepalive
	taskBlackcat
	taskGrowth
)

// nextWake 返回 now 之后最近的唤醒时刻，以及该时刻需要执行的全部任务。
// 多类任务若配到同一小时（如签到与旅行都含 9），该时刻多类任务需一并执行。
// 已显式禁用的任务不进候选（nextFire 对其零值返回零时间，nextWake 再跳过零时点）。
// 排程参数在 schedMu 下快照，与 Reconfigure 的并发写隔离。
func (s *Scheduler) nextWake(now time.Time) (time.Time, []taskKind) {
	s.schedMu.Lock()
	checkinHours, keepaliveHours, blackcatHours := s.cfg.CheckinHours, s.cfg.KeepaliveHours, s.cfg.BlackcatHours
	travelHours, activityHours := s.cfg.TravelHours, s.cfg.ActivityHours
	checkinOff, keepaliveOff, blackcatOff := s.cfg.CheckinDisabled, s.cfg.KeepaliveDisabled, s.cfg.BlackcatDisabled
	checkinRandomOn := s.cfg.CheckinRandomEnabled
	growthHours, growthOff := s.cfg.GrowthHours, s.cfg.GrowthDisabled
	travelOff, activityOff := s.cfg.TravelDisabled, s.cfg.ActivityDisabled
	s.schedMu.Unlock()

	type slot struct {
		at   time.Time
		kind taskKind
	}
	var slots []slot
	if !checkinOff && !checkinRandomOn {
		slots = append(slots, slot{nextFire(now, checkinHours), taskCheckin})
	}
	if !travelOff {
		slots = append(slots, slot{nextFire(now, travelHours), taskTravel})
	}
	if !activityOff {
		slots = append(slots, slot{nextFire(now, activityHours), taskActivity})
	}
	if !keepaliveOff {
		slots = append(slots, slot{nextFire(now, keepaliveHours), taskKeepalive})
	}
	if !blackcatOff {
		slots = append(slots, slot{nextFire(now, blackcatHours), taskBlackcat})
	}
	if !growthOff {
		slots = append(slots, slot{nextFire(now, growthHours), taskGrowth})
	}
	var earliest time.Time
	for _, sl := range slots {
		if sl.at.IsZero() {
			continue
		}
		if earliest.IsZero() || sl.at.Before(earliest) {
			earliest = sl.at
		}
	}
	if earliest.IsZero() {
		return time.Time{}, nil
	}
	var kinds []taskKind
	for _, sl := range slots {
		if !sl.at.IsZero() && sl.at.Equal(earliest) {
			kinds = append(kinds, sl.kind)
		}
	}
	return earliest, kinds
}

// wakeupGraceDelay 迟到唤醒补跑的派发前网络宽限：Windows Modern Standby exit 后
// 网络栈/DNS 1-2s 才恢复（issue #152 实测 dial tcp lookup no such host 与
// Kernel-Power 507 standby exit ≤1s 重合），宽限 5s 覆盖 90%+ 唤醒场景。
// 只对迟到补跑生效（准点触发零延迟），零配置。测试可缩短（与
// travelAccountDelay「测试可置 0」同口径）。
var wakeupGraceDelay = 5 * time.Second

// wakeupLateThreshold 迟到判定阈值：now 晚于槽位计划时刻超过 1s 才算迟到补跑。
// 毫秒级抖动（timer 正常触发的偏移量级）不算，避免准点触发被误宽限。
const wakeupLateThreshold = 1 * time.Second

// awaitWakeupGrace 迟到唤醒补跑派发前的网络宽限：槽位时刻已过点超过阈值
// （机器刚从睡眠唤醒）时先等满 wakeupGraceDelay 让网络栈/DNS 就绪再派发。
// 准点/阈值内抖动零延迟直接放行。ctx 取消立即返回 false（优雅停机不等宽限
// 睡满，本批放弃，下轮 nextWake 照旧从"现在"起算）。返回是否继续派发。
func awaitWakeupGrace(ctx context.Context, planned time.Time) bool {
	if late := time.Since(planned); late <= wakeupLateThreshold {
		return ctx.Err() == nil // 准点触发：零延迟放行
	}
	log.Printf("wakeup grace %s: late catch-up for slot %s", wakeupGraceDelay, planned.Format("15:04"))
	return sleepCtx(ctx, wakeupGraceDelay)
}

// wallclockCheckStep 墙钟校验段长：等待槽位时单次 timer 的最大时长，每段醒来用
// 墙钟重判是否到点。值是「时点精度」与「空闲唤醒频率」的折中——60s 段内时点
// 偏差上限 60s，对签到/保活类任务足够。
const wallclockCheckStep = time.Minute

// slotWake waitSlot 的三态结果。
type slotWake int

const (
	slotFired  slotWake = iota // 墙钟已到达计划时点：补跑本批
	slotRearm                  // 排程已变（Reconfigure）：上层重算下一次唤醒
	slotCancel                 // ctx 取消：上层优雅退出
)

// waitSlot 分段等待到 next 的**墙钟**时刻（next 由 nextFire 用 time.Date 构造、
// 不携带单调读数，time.Until 对它是纯墙钟差）。
//
// 为什么不一把 time.NewTimer(time.Until(next)) 睡到底：timer 的等待基于单调时钟，
// macOS / Windows Modern Standby 睡眠会冻结它——睡眠时长不足整个等待时，fire
// 被顺延「睡眠时长」（墙钟已过点、timer 还要继续等），时点被错过且不会立即补跑；
// 睡眠时长超过整个等待时倒是无害的（唤醒瞬间 timer 到期，awaitWakeupGrace 补跑）。
// 分段睡、每段醒来用墙钟重判，把冻结的影响限制在一段之内：睡眠结束后的第一段
// 末尾必然发现「墙钟已越过时点」并立即补跑，偏差上限 = step + 睡眠落段余量。
//
// ctx 取消 / rearmSchedule（在线改配置重排）在每段的 select 里随时返回，段长
// 不影响两者响应性。返回三态见 slotWake。
func (s *Scheduler) waitSlot(ctx context.Context, next time.Time, step time.Duration) slotWake {
	for {
		wallRemain := time.Until(next)
		if wallRemain <= 0 {
			return slotFired
		}
		d := wallRemain
		if d > step {
			d = step
		}
		timer := time.NewTimer(d)
		select {
		case <-ctx.Done():
			timer.Stop()
			return slotCancel
		case <-s.rearmSchedule:
			timer.Stop()
			return slotRearm
		case <-timer.C:
			// 段末回到循环顶用墙钟重判：正常推进时若干段后到点；单调时钟被
			// 睡眠冻结时，墙钟大幅前进，至多一段之后即到点补跑。
		}
	}
}

// Run 主循环，阻塞直到 ctx 取消。
// Reconfigure 触发 rearmSchedule 时提前唤醒重算（新时点/开关立即生效）。
func (s *Scheduler) Run(ctx context.Context) {
	for {
		next, kinds := s.nextWake(time.Now())
		if next.IsZero() {
			// 四类任务全部禁用：不空转，等重排通知（在线改配置重新启用）或退出信号。
			select {
			case <-ctx.Done():
				return
			case <-s.rearmSchedule:
				continue
			}
		}
		switch s.waitSlot(ctx, next, wallclockCheckStep) {
		case slotCancel:
			return
		case slotRearm:
			continue // 排程已变：重算下一次唤醒
		case slotFired:
			// 到点任务在排程时确定（不依赖唤醒时刻的小时数），迟到唤醒也不会漏跑。
			// 迟到唤醒（睡眠跨过槽位时刻，timer 在唤醒瞬间才到期）先等网络宽限：
			// 唤醒瞬间 DNS 未就绪，零宽限派发等于把唯一一次补跑机会打在注定失败
			// 的窗口里（issue #152）；准点触发零延迟不受影响。
			if !awaitWakeupGrace(ctx, next) {
				return // ctx 取消：放弃本批，优雅退出
			}
			// 唤醒时全部并行派发：每类一个 goroutine，慢任务族（如活跃上报
			// 多号 × 间隔 ≈ 数分钟睡眠）不再阻塞同槽其他任务族；返回前等全部
			// 任务收尾（下一轮 nextWake 照旧从"现在"起算，多轮重叠的风险与
			// 串行版相同——nextWake 只挑现在之后的时点）。
			s.runBatch(ctx, kinds)
		}
	}
}

// runBatch 并行派发一批任务（同一唤醒时刻的多类任务），等全部完成返回。
// ctx 取消时由各任务内部的可取消等待快速收尾。
func (s *Scheduler) runBatch(ctx context.Context, kinds []taskKind) {
	var wg sync.WaitGroup
	for _, k := range kinds {
		wg.Add(1)
		go func(k taskKind) {
			defer wg.Done()
			switch k {
			case taskCheckin:
				s.RunCheckinNow()
			case taskTravel:
				s.RunTravelNow()
			case taskActivity:
				s.runActivity(ctx)
			case taskKeepalive:
				// 定时排程默认全量滚动刷 RT（可用 KeepaliveRefreshWindow>0 启用临期
				// 窗口），账号间隔 + 429 熔断；手动「立即保活」走 RunKeepaliveNow。
				s.runKeepalive(ctx, false)
			case taskBlackcat:
				s.RunBlackcatNow()
			case taskGrowth:
				// 成长任务队列：回调在 panel 侧异步启动（返回不等执行完），nil 未挂载则跳过。
				s.schedMu.Lock()
				hook := s.cfg.GrowthHook
				s.schedMu.Unlock()
				if hook != nil {
					hook()
				}
			}
		}(k)
	}
	wg.Wait()
}

// sleepCtx 可取消的等待：ctx 取消立即返回 false（优雅停机不必等限速睡醒），
// 等满返回 true。d<=0 立即放行。
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// RunCheckinNow 立即对所有账号执行签到 + 余额刷新 + 解冻。
// 冷却中的账号也参与（签到就是为了解冻它们）；禁用账号默认跳过——
// 若 schedule.include_disabled_in_tasks 打开则一并执行（禁用只关选号，不停保号）。
// 旅行已从签到剥离为独立排程（travel_hours），不再搭签到便车。
// 末尾追加连登管家（streak.go）：可兑换档位自动兑换 + 抽奖次数自动抽完——
// 连登兑换按天数解锁，挂在每日签到后即「到天数那天自动完成兑换→抽奖闭环」。
func (s *Scheduler) RunCheckinNow() {
	expiringSoon := s.ExpiringSoonWindow()
	includeDisabled := s.includeDisabledInTasks()
	for _, st := range s.cfg.Pool.List() {
		if st.Disabled && !includeDisabled {
			continue
		}
		a := s.cfg.Pool.AuthByUID(st.UID)
		if a == nil || a.RefreshTokenValue() == "" {
			continue
		}
		func() {
			// 国际版（realm=global）账号照常签到：实测上游每日签到接口
			// /billing/meter/daily-checkin（404 回退 /v2/...）可用，面板单号签到亦不跳过 global。
			// 企业版无签到体系：上游对 POST /v2/billing/meter/daily-checkin 直接
			// 400 code 10001「企业账号不支持该操作」。跳过签到，但**不 continue**——
			// 下方余额查询照常跑（企业额度走 get-enterprise-user-usage 口径，且是
			// credit_floor 判定与面板额度展示的唯一数据源）。
			if !a.IsEnterprise() {
				if !s.randomCheckin.tryBeginAccountCheckin(st.UID) {
					// 随机调度/立即尝试/上一轮手动正在签这个号：跳过本次 DailyCheckin，
					// 但下方余额查询解冻照常执行。
					log.Printf("checkin %s: 该账号正在签到中，跳过本次签到（仅刷新余额）", logfmt.Label(st.UID, st.Nickname))
				} else {
					defer s.randomCheckin.endAccountCheckin(st.UID)
					// 请求日在北京时间日界内固定记录：23:59:59 发出、00:00:05 返回的
					// 请求不会把新一天误标已签。
					reqDay := pool.CheckinDayNow()
					if err := s.cfg.Upstream.DailyCheckin(a); err != nil {
						// "今天已签到"是幂等成功（上游对重复签到返回 code!=0），不再当失败打 error 行。
						if upstream.IsAlreadyCheckin(err) {
							s.cfg.Pool.NoteCheckinDoneOn(st.UID, reqDay)
							s.randomCheckin.markCheckinSuccess(s, st.UID, reqDay, "今天已签到（幂等）")
							log.Printf("checkin %s: 今天已签到（幂等）", logfmt.Label(st.UID, st.Nickname))
						} else {
							log.Printf("checkin %s: %v", logfmt.Label(st.UID, st.Nickname), err)
						}
						// 其余业务错误也继续走余额查询
					} else {
						// 首次签到成功此前静默——排查「签到到底跑没跑」时无迹可循（幂等行只在
						// 重复触发时出现），成功也落一行。
						s.cfg.Pool.NoteCheckinDoneOn(st.UID, reqDay)
						s.randomCheckin.markCheckinSuccess(s, st.UID, reqDay, "签到成功")
						log.Printf("checkin %s: 签到成功", logfmt.Label(st.UID, st.Nickname))
					}
				}
			}
			// 分桶查余额：配置窗口内的积分单独标记，同时记录最早未来到期批次与
			// 按自然日聚合的全部批次（首页快照与「检查」共用同一口径）。
			remain, total, expiring, earliestAt, earliestRemaining, buckets, err := s.cfg.Upstream.UserResourceSnapshot(a, expiringSoon)
			if err != nil {
				log.Printf("user-resource %s: %v", logfmt.Label(st.UID, st.Nickname), err)
				return
			}
			s.cfg.Pool.ReenableIfCredits(st.UID, remain, total)
			s.cfg.Pool.SetCreditsSnapshot(st.UID, pool.CreditsSnapshot{
				Remain:            remain,
				Total:             total,
				Expiring:          expiring,
				EarliestAt:        earliestAt,
				EarliestRemaining: earliestRemaining,
				ExpiryBuckets:     poolExpiryBuckets(buckets),
			})
		}()
	}
	s.RunStreakBonusNow()
	s.randomCheckin.markStreakDoneToday(s)
}

// RunActivityNow 立即对池内所有可用账号执行一次对话活跃上报。
// 禁用账号默认跳过（schedule.include_disabled_in_tasks 打开时一并上报）；
// 无 AccessToken 的跳过；账号间限速 activityAccountDelay。
// CN 与 global 账号**都上报**（PR #45 实测国际版 /v2/report 在 workbuddy.ai 上
// code=0 OK，点亮连登）；一条上报同时点亮 growth 连登 + 解锁 first_buddy 任务。
// 上报成功后续跑 streak 自检（checkActivityStreak）：回读连登天数，发现
// 「上报 200 但 streak 没涨」的静默丢弃（只读 oracle，不做重试）。
// RunActivityNow 是无 ctx 的外部入口（面板/测试一次性触发）；排程主循环走
// runActivity（ctx 取消时立即放弃剩余账号，不等限速睡满）。
func (s *Scheduler) RunActivityNow() {
	s.runActivity(context.Background())
}

// runActivity 活跃上报遍历，随 ctx 取消立即退出。
func (s *Scheduler) runActivity(ctx context.Context) {
	first := true
	includeDisabled := s.includeDisabledInTasks()
	for _, st := range s.cfg.Pool.List() {
		if st.Disabled && !includeDisabled {
			continue
		}
		a := s.cfg.Pool.AuthByUID(st.UID)
		if a == nil || a.AccessTokenValue() == "" {
			continue
		}
		// 企业版跳过活跃上报：/v2/report 本身返回 200（不报错），但它唯一的作用是
		// 点亮 growth 连登天数 / 解锁 first_buddy 领养——这两者对企业号都是 403
		// （「growth system is only available for personal users」），即**零收益**。
		// 该类"静默无效"最易被忽略（日志无异常），故显式跳过，不给上游多发一次请求。
		// enterpriseId 为空的个人号（含带 token_source=enterprise_switch 的常规授权 token）
		// 默认照常上报；真企业号始终跳过，严格会话门控开关开启时才按旧口径跳过切换会话。
		if s.skipGrowthTaskAccount(a) {
			continue
		}
		// global 账号同样上报（PR #45 实测国际版 /v2/report 在 workbuddy.ai 上 code=0 OK，
		// 点亮连登）；realmBase 路由/头由 upstream.billingJSON/BillingHeaders 按 realm 切，
		// 无需改动 upstream。此处曾按「D4 门控：global 无活跃体系」跳过 global，实测该
		// 判断不成立——国际版 /v2/report 可用，跳过即国际版账号永远点不亮连登（上游
		// a190252 同口径修复）。travel 的 global 门控不受影响，仍跳过；签到已放开 global。
		if !first {
			if !sleepCtx(ctx, activityAccountDelay) {
				return // 优雅停机：不等限速睡满，剩余账号下轮再报
			}
		}
		first = false
		cid := fmt.Sprintf("wb2api-%d", time.Now().UnixMilli())
		if err := s.cfg.Upstream.ReportChatActivity(a, cid, ""); err != nil {
			log.Printf("activity %s: %v", logfmt.Label(a.UID, a.Nickname), err)
			continue
		}
		s.checkActivityStreakAsync(ctx, a) // 上报成功 → 带延迟容忍回读 streak 自检
	}
}

// checkActivityStreak 上报成功后回读连登天数（只读 oracle，发现静默失败）。
// 背景：REPORT-active-map.md §2 实测「上报 200 但静默丢弃」（缺 userId 时 progress 不动），
// 上报 200 ≠ streak 计分——需要回读验证闭环。
// 异常检测口径：days==0 → warn（report OK but streak.days=0 (silent drop?)）；
// GET 失败 → warn 但不影响主流程（上报本身已成功，按天幂等，不做重试）。
// 日志每号一行、一眼可 grep：`activity %s: streak days=%d`（成功也打，方便对账）。
// 返回 true 表示「上报 OK 但 streak 可疑」（days==0 或回读失败），供测试断言。
func (s *Scheduler) checkActivityStreak(a *auth.Auth) bool {
	days, err := s.cfg.Upstream.GrowthStreak(a)
	if err != nil {
		log.Printf("activity %s: streak check failed (report OK): %v", logfmt.Label(a.UID, a.Nickname), err)
		return true
	}
	if days == 0 {
		log.Printf("activity %s: report OK but streak.days=0 (silent drop?)", logfmt.Label(a.UID, a.Nickname))
		return true
	}
	log.Printf("activity %s: streak days=%d", logfmt.Label(a.UID, a.Nickname), days)
	return false
}

// activityStreakRecheckDelays 上报后回读 streak 的重试等待间隔（容忍上游异步计分延迟）。
// 2026-12-25 线上实测：/v2/report 返回 200 后立即回读 days 仍为 0 的号，在约 1 分钟内
// 陆续变为 days>=1 全部点亮——立即回读会把正常异步延迟误判成「静默丢弃」。变量化供测试置空加速。
var activityStreakRecheckDelays = []time.Duration{5 * time.Second, 10 * time.Second}

// checkActivityStreakAsync 上报成功后的异步容忍自检：首次回读 days>0 立即返回 true（点亮）；
// days==0 或回读失败时启动后台 goroutine 按 activityStreakRecheckDelays 等待重读（ctx 取消立即停止），
// 不阻塞活跃上报主遍历（避免数十账号各重试 15s 把整轮上报拉长十几分钟）。
// 首个返回值表示「首次同步回读已确认点亮」；checkActivityStreak 保留单次同步语义供既有单测使用。
func (s *Scheduler) checkActivityStreakAsync(ctx context.Context, a *auth.Auth) bool {
	if !s.checkActivityStreak(a) {
		return true
	}
	go func() {
		for _, d := range activityStreakRecheckDelays {
			if d > 0 && !sleepCtx(ctx, d) {
				return // 优雅停机/ctx 取消：放弃剩余重读
			}
			if !s.checkActivityStreak(a) {
				return // 异步重读已点亮，日志已打印 days
			}
		}
	}()
	return false
}

// keepaliveRefreshWindowDefault 自动保活的默认临期窗口：0 = 不裁剪，每天定时
// 全量滚动刷新 RT。上游 RT 寿命未经实测（只实测了 AT 的 expiresIn≈60d），默认
// 不拿全量保活去赌「AT 到期前才刷 RT」——闲置号若 RT 寿命短于 AT 会静默失效成
// 12153；设 >0（如 24h）才启用临期窗口，只刷窗口内的号。保活 429 的根因是「全池
// 零间隔瞬时并发」，由账号间隔 + 429 熔断解决，不靠砍刷新频率。
const keepaliveRefreshWindowDefault time.Duration = 0

// keepaliveManualGapDefault 手动「立即保活」账号间温和间隔（老测试池最多 2 个号
// 仅多睡 ~0.3s）；自动排程用 2s~5s 随机抖动避免同相位批量撞上游 refresh 限流。
const keepaliveManualGapDefault = 300 * time.Millisecond

// defaultKeepaliveAutoGap 自动保活账号间随机间隔：2s + [0, 3s] 抖动。
func defaultKeepaliveAutoGap() time.Duration {
	return 2*time.Second + time.Duration(rand.IntN(3001))*time.Millisecond
}

// keepaliveGapDuration 本轮保活账号间间隔：手动/自动分别取实例字段，nil 回落默认。
func (s *Scheduler) keepaliveGapDuration(force bool) time.Duration {
	if force {
		if s.keepaliveManualGapFn != nil {
			return s.keepaliveManualGapFn()
		}
		return keepaliveManualGapDefault
	}
	if s.keepaliveGapFn != nil {
		return s.keepaliveGapFn()
	}
	return defaultKeepaliveAutoGap()
}

// RunKeepaliveNow 立即对所有账号刷新 token；session 死亡的自动禁用。
// 手动/外部显式触发保持全量强刷语义（不受临期窗口限制）：面板「立即保活」按钮
// 与既有测试依赖该语义；定时排程走 runKeepalive(ctx, false)。
// 与自动排程并发时阻塞等待当前轮结束再跑（防手动连点/与定时保活叠加）。
// 禁用账号默认跳过；若 schedule.include_disabled_in_tasks 打开，禁用号也会续期 token
// （这是轮换用法下把闲置号保持可用的关键），但**不再对已禁用的号重复计数 12153**——
// 它已经是终态，再计一次只会打出一行「— 禁用」的误导日志。
// 12153 禁用走 Pool.NoteSessionDead 的**连续计数**语义：一次刷新失败不再立即杀号，
// 连续 sessionDeadThreshold 次（3 次）才禁用（P0-1：13 个 disabled 号全是历史误判）。
// 刷新成功 → ClearSessionDead 清计数（错误判定的账号有复活路径）。
func (s *Scheduler) RunKeepaliveNow() {
	s.runKeepalive(context.Background(), true)
}

// runKeepalive 保活主流程。force=true（手动触发）全量强刷，账号间隔 300ms；
// force=false（定时排程）默认全量刷（仅当配置 KeepaliveRefreshWindow > 0 时跳过
// 未临期账号），账号间隔 2s~5s 随机抖动。遇 429 立即熔断本轮（不写 Pool.Cooldown：
// 保活本轮不会重试该号，写账号级冷却会误伤健康聊天号并擦掉 6004 模型级冷却）。
// ctx 取消时在账号间隔处立即收尾。
func (s *Scheduler) runKeepalive(ctx context.Context, force bool) {
	if force {
		s.keepaliveMu.Lock()
	} else if !s.keepaliveMu.TryLock() {
		log.Printf("keepalive: previous round still running, skip this tick")
		return
	}
	defer s.keepaliveMu.Unlock()

	includeDisabled := s.includeDisabledInTasks()
	window := s.keepaliveRefreshWindow()
	type keepaliveTarget struct {
		st pool.Status
		a  *auth.Auth
	}
	checked, skipped := 0, 0
	var targets []keepaliveTarget
	for _, st := range s.cfg.Pool.List() {
		checked++
		if st.Disabled && !includeDisabled {
			continue
		}
		a := s.cfg.Pool.AuthByUID(st.UID)
		if a == nil || a.RefreshTokenValue() == "" {
			continue
		}
		if !force && window > 0 && !a.NeedsRefresh(window) {
			skipped++
			continue
		}
		targets = append(targets, keepaliveTarget{st: st, a: a})
	}
	refreshed := 0
	defer func() {
		log.Printf("keepalive: checked %d accounts, refreshed %d (skip not-near-expiry %d)", checked, refreshed, skipped)
	}()
	for i, t := range targets {
		st, a := t.st, t.a
		err := s.cfg.Upstream.RefreshToken(a)
		if err != nil {
			log.Printf("keepalive %s: %v", logfmt.Label(st.UID, st.Nickname), err)
			var ue *upstream.Error
			isUE := errors.As(err, &ue)
			if isUE && ue.Kind == upstream.ErrSessionDead {
				if !st.Disabled && s.cfg.Pool.NoteSessionDead(st.UID) {
					log.Printf("keepalive %s: 连续 %d 次 12153 session dead — 禁用", logfmt.Label(st.UID, st.Nickname), pool.SessionDeadThreshold())
				}
			} else if isUE && (ue.Kind == upstream.ErrSoftRate || ue.Status == http.StatusTooManyRequests || ue.RetryAfter > 0) {
				// 不写 Pool.Cooldown：保活本轮不重试该号，账号级冷却会拖累聊天选号
				// 且擦掉该号已有的 6004 模型级冷却；熔断本轮即可保住剩余账号。
				log.Printf("WARN: keepalive %s: 429 rate limited，本轮保活熔断（剩余 %d 个账号不再刷新）",
					logfmt.Label(st.UID, st.Nickname), len(targets)-1-i)
				return
			}
			// 其它错误（5xx/网络等）：只记日志继续下一个，不写 Pool.Cooldown。
		} else {
			s.cfg.Pool.ClearSessionDead(st.UID) // 刷新成功清误判计数，失败不该累计
			if err := a.SaveAtomic(); err != nil {
				log.Printf("keepalive %s save: %v", logfmt.Label(st.UID, st.Nickname), err)
			}
			refreshed++
		}
		// 实际发过一次 RefreshToken 且后面还有待刷账号才间隔；ctx 取消立即收尾。
		if i+1 < len(targets) {
			if d := s.keepaliveGapDuration(force); d > 0 && !sleepCtx(ctx, d) {
				return
			}
		}
	}
}

// keepaliveRefreshWindow 当前自动保活临期窗口；<=0 表示不裁剪（默认全量滚动刷）。
func (s *Scheduler) keepaliveRefreshWindow() time.Duration {
	s.schedMu.Lock()
	w := s.cfg.KeepaliveRefreshWindow
	s.schedMu.Unlock()
	if w <= 0 {
		return keepaliveRefreshWindowDefault
	}
	return w
}

// poolExpiryBuckets 把 upstream 的按日到期批次转换为 pool 结构。两个包字段同构，
// 手工转换是为了不让底层 pool 反向依赖 upstream。
func poolExpiryBuckets(in []upstream.ExpiryBucket) []pool.ExpiryBucket {
	if len(in) == 0 {
		return nil
	}
	out := make([]pool.ExpiryBucket, len(in))
	for i, b := range in {
		out[i] = pool.ExpiryBucket{Date: b.Date, ExpireAt: b.ExpireAt, Remain: b.Remain}
	}
	return out
}

// RunBalanceRefreshNow 并发查询余额并更新池内 credits。
// 账号范围：默认跳过禁用账号；schedule.include_disabled_in_tasks 打开时一并刷新
// （轮换用法下据此判断下一个该启用谁）。注意 ReenableIfCredits 对 disabled 是
// no-op，所以本开关**不会**导致禁用号被自动解冻——它只让已有账号的积分保持新鲜。
// 解冻语义与签到一致（ReenableIfCredits：余额 > 0 的冷却账号自动解冻），
// 但不做签到、不刷新 token——只让"积分"这个观测量保持新鲜。
// 供两类入口复用：后台周期任务（StartBalanceRefresh）与面板手动全量刷新。
func (s *Scheduler) RunBalanceRefreshNow() {
	var wg sync.WaitGroup
	expiringSoon := s.ExpiringSoonWindow()
	includeDisabled := s.includeDisabledInTasks()
	for _, st := range s.cfg.Pool.List() {
		if st.Disabled && !includeDisabled {
			continue
		}
		a := s.cfg.Pool.AuthByUID(st.UID)
		if a == nil {
			continue
		}
		wg.Add(1)
		go func(a *auth.Auth, uid string) {
			defer wg.Done()
			remain, total, expiring, earliestAt, earliestRemaining, buckets, err := s.cfg.Upstream.UserResourceSnapshot(a, expiringSoon)
			if err != nil {
				log.Printf("balance %s: %v", logfmt.Label(uid, a.Nickname), err)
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
			}(a, st.UID)
	}
	wg.Wait()
	s.lastBalanceRefresh.Store(time.Now().UnixNano())
}

// StartBalanceRefresh 后台周期性余额刷新（独立 ticker goroutine，ctx 取消即停）。
// interval<=0 不启动（schedule.balance_refresh_enabled=false 时 main 不调用即可）。
// 独立于 Run 的小时制排程：余额是分钟级观测量，不值得为它扩展 nextFire 的粒度。
// 运行期可用 SetBalanceInterval 热改间隔（下一轮生效）。
func (s *Scheduler) StartBalanceRefresh(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	s.balanceInterval.Store(int64(interval))
	go func() {
		// 启动即刷一轮：进程重启（含升级到带按日批次的版本）后旧 state 可能没有
		// credits_expiry_buckets；不等第一个 ticker，首页快照就能拿到与「检查」
		// 同口径的完整数据，避免升级后前 5 分钟仍显示旧口径。
		s.RunBalanceRefreshNow()
		var logged time.Duration
		for {
			cur := time.Duration(s.balanceInterval.Load())
			if cur != logged {
				log.Printf("scheduler: 余额后台刷新每 %s（暂停中显示 0s）", cur)
				logged = cur
			}
			if cur <= 0 {
				// 被热改暂停：等重排通知（重新启用时唤醒）或退出。
				select {
				case <-ctx.Done():
					return
				case <-s.rearmBalance:
					continue
				}
			}
			timer := time.NewTimer(cur)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-s.rearmBalance:
				timer.Stop() // 间隔已变：立刻按新值重算
			case <-timer.C:
				s.RunBalanceRefreshNow()
			}
		}
	}()
}

// StartTaskSweep 后台周期性任务补领清扫（独立 ticker goroutine，ctx 取消即停）。
// 与 StartBalanceRefresh 同款结构；interval<=0 不启动（面板关闭开关时 main 不
// 调用即可），运行期可用 SetTaskSweepInterval 热改间隔（下一轮生效）。
//
// 与成长队列（GrowthHook，小时制）的区别：队列执行的是**行为链路**（真实对话、
// 事件上报）成本高；清扫只做 accept/claim 两条幂等读改请求，分钟级跑也几乎零
// 负担，却能补上「达标的任务没人领奖」这条长期缺失的链路（issue #174）。
func (s *Scheduler) StartTaskSweep(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	s.sweepInterval.Store(int64(interval))
	go func() {
		var logged time.Duration
		for {
			cur := time.Duration(s.sweepInterval.Load())
			if cur != logged {
				log.Printf("scheduler: 任务补领清扫每 %s（暂停中显示 0s）", cur)
				logged = cur
			}
			if cur <= 0 {
				// 被热改暂停：等重排通知（重新启用时唤醒）或退出。
				select {
				case <-ctx.Done():
					return
				case <-s.rearmSweep:
					continue
				}
			}
			timer := time.NewTimer(cur)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-s.rearmSweep:
				timer.Stop() // 间隔已变：立刻按新值重算
			case <-timer.C:
				s.schedMu.Lock()
				hook := s.cfg.TaskSweepHook
				s.schedMu.Unlock()
				if hook != nil {
					hook()
				}
			}
		}
	}()
}

// RunTaskSweepNow 立刻跑一轮任务补领清扫（手动触发/测试用）。
func (s *Scheduler) RunTaskSweepNow() {
	s.schedMu.Lock()
	hook := s.cfg.TaskSweepHook
	s.schedMu.Unlock()
	if hook != nil {
		hook()
	}
}

// SetTaskSweepHook 挂载/替换任务补领清扫回调（panel 构造晚于 scheduler，事后接线）。
func (s *Scheduler) SetTaskSweepHook(fn func()) {
	s.schedMu.Lock()
	s.cfg.TaskSweepHook = fn
	s.schedMu.Unlock()
}

// SetTaskSweepInterval 热改任务补领清扫间隔；<=0 表示暂停循环（面板关闭该开关时）。
func (s *Scheduler) SetTaskSweepInterval(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.sweepInterval.Store(int64(d))
	poke(s.rearmSweep)
}

// SetBalanceInterval 热改余额刷新间隔；<=0 表示暂停循环（面板关闭该开关时）。
func (s *Scheduler) SetBalanceInterval(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.balanceInterval.Store(int64(d))
	poke(s.rearmBalance)
}

// BalanceInterval 当前余额后台刷新间隔（0=暂停）。面板 overview 据此告诉用户
// 「到期提醒」卡片的数据节奏，而不是让 5 秒界面轮询冒充数据新鲜度。
func (s *Scheduler) BalanceInterval() time.Duration {
	return time.Duration(s.balanceInterval.Load())
}

// BalanceRefreshedAt 最近一次后台余额刷新的完成时刻（零值 = 尚未跑过）。
func (s *Scheduler) BalanceRefreshedAt() time.Time {
	if v := s.lastBalanceRefresh.Load(); v != 0 {
		return time.Unix(0, v)
	}
	return time.Time{}
}
