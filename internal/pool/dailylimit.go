package pool

import (
	"log"
	"math"
	"time"
)

// 日消耗积分上限：每个账号可按北京时间自然日累计上游 usage.credit，达到上限后
// 当日不再参与选号（选号/可用性/统计门控统一用 dailyLimitReachedLocked 判定）。
//
// 口径要点：
//   - 默认上限按账号域区分：CN 400 / global 50（pool.New 初始化）；
//     单号 dailyLimitCustom 可覆盖：>0 自定义上限、0 跟随默认、-1 不限。
//   - 日界固定北京时间（UTC+8），直接复用签到日界 checkinDayString（cooldown.go）。
//   - 达上限只影响选号/可用性判断，**绝不修改 until/coolKind/disabled/paused**：
//     不需要定时任务，跨日后 dailyDay != 今天 自然视为今日消耗 0，比较即为 false。
//   - dailyLimitReachedLocked 等 helper 只读不改字段（RLock 路径可安全调用）。

// SetDailyCreditLimits 设置 CN / global 默认日消耗积分上限（0 = 不设默认上限）。
// 负值钳为 0（不设默认上限）。默认上限来自 config.json，不需要置 dirty。
func (p *Pool) SetDailyCreditLimits(cn, global int64) {
	if cn < 0 {
		cn = 0
	}
	if global < 0 {
		global = 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dailyLimitCN = cn
	p.dailyLimitGlobal = global
}

// DailyCreditLimits 返回当前 CN / global 默认日消耗积分上限。
func (p *Pool) DailyCreditLimits() (cn, global int64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.dailyLimitCN, p.dailyLimitGlobal
}

// SetDailyCreditLimit 设置单号日消耗上限（limit>0 自定义、0 跟随默认、-1 不限），
// 账号不存在或 limit < -1 返回 false。
func (p *Pool) SetDailyCreditLimit(uid string, limit int64) bool {
	if limit < -1 {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.byUID[uid]
	if !ok {
		return false
	}
	e.dailyLimitCustom = limit
	p.dirty.Store(true)
	return true
}

// AddDailyCredit 累计该账号当日已消耗积分（上游 usage.credit 口径）。
// 跨北京时间自然日时自动重置当日累计；credit 非正或非法值直接忽略。
func (p *Pool) AddDailyCredit(uid string, credit float64) {
	if uid == "" || credit <= 0 || math.IsNaN(credit) || math.IsInf(credit, 0) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.byUID[uid]
	if !ok {
		return
	}
	day := checkinDayString(time.Now())
	if e.dailyDay != day {
		e.dailyDay = day
		e.dailySpent = 0
	}
	before := e.dailySpent
	e.dailySpent += credit
	p.dirty.Store(true)
	// 跨上限瞬间打一条日志方便运维观察（只在第一次越过上限时打，不刷屏）。
	if eff := p.effectiveDailyLimitLocked(e); eff > 0 && before < float64(eff) && e.dailySpent >= float64(eff)-1e-9 {
		log.Printf("[pool] daily credit limit reached uid=%s spent=%.2f limit=%d（今日停止选号，次日北京时间零点恢复）", uid, e.dailySpent, eff)
	}
}

// effectiveDailyLimitLocked 计算账号当前生效的日消耗积分上限（>0 有限额，0 = 不限）。
// 单号覆盖优先：>0 自定义、-1 不限、0 跟随域默认（global 用 dailyLimitGlobal，
// 其他用 dailyLimitCN）。调用方必须已持有 p.mu（读锁或写锁均可）。纯读不改 entry。
func (p *Pool) effectiveDailyLimitLocked(e *entry) int64 {
	if e.dailyLimitCustom > 0 {
		return e.dailyLimitCustom
	}
	if e.dailyLimitCustom == -1 {
		return 0
	}
	if e.a != nil && e.a.Realm() == "global" {
		return p.dailyLimitGlobal
	}
	return p.dailyLimitCN
}

// dailySpentTodayLocked 返回账号今日（北京时间自然日）已消耗积分；跨日或脏值返回 0。
// 纯读不改字段：跨日**不**在此重置 dailyDay/dailySpent（RLock 路径安全）。
func (p *Pool) dailySpentTodayLocked(e *entry, now time.Time) float64 {
	if e.dailyDay != checkinDayString(now) || e.dailySpent < 0 {
		return 0
	}
	return e.dailySpent
}

// dailyLimitReachedLocked 报告账号今日是否已达日消耗上限。
// 生效上限 <= 0（不限）恒 false；跨日视为今日消耗 0、恒 false。
// 比较加 1e-9 epsilon：防止浮点累加（如 49.999999999）差一丝不触发。
// 纯读不改字段。调用方必须已持有 p.mu（读锁或写锁均可）。
func (p *Pool) dailyLimitReachedLocked(e *entry, now time.Time) bool {
	eff := p.effectiveDailyLimitLocked(e)
	if eff <= 0 {
		return false
	}
	return p.dailySpentTodayLocked(e, now) >= float64(eff)-1e-9
}
