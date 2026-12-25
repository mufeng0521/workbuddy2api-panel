// 延迟感知选号：记录成功流式首字节延迟（TTFB）EWMA，并按候选相对中位数
// 对慢号做温和的乘性降权。开关默认关闭，关闭时权重与旧行为完全一致。
package pool

import (
	"sort"
	"time"
)

const (
	// latencyEwmaAlpha TTFB EWMA 平滑系数（约 5 次观测收敛）：单次抖动不主导选号。
	latencyEwmaAlpha = 0.3
	// latencyFactorMin / latencyFactorMax 延迟乘性因子的夹取范围。
	// 极端慢号压到 0.2 而不是 0：保留低概率半开试探机会，不会永久饿死慢号。
	// 上限 2.0 防止快号一家独大，避免「快者愈快」的过度集中。
	latencyFactorMin = 0.2
	latencyFactorMax = 2.0
)

// SetLatencyAware 开启/关闭延迟感知选号（默认 false = 关闭，完全保持现状权重）。
// 与其它 pool.* 参数一致，面板保存配置后经同一条热应用路径立即生效。
func (p *Pool) SetLatencyAware(enabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.latencyAware = enabled
}

// LatencyAware 报告延迟感知选号开关当前状态（只读，热改安全）。
func (p *Pool) LatencyAware() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.latencyAware
}

// NoteLatency 记录一次成功流式首字节延迟（毫秒），更新该账号的 TTFB EWMA：
// α=0.3，newEwma = 0.3*ms + 0.7*oldEwma；首次（样本数 0 或 oldEwma<=0）直接取 ms。
// 仅由 server 在流式成功且拿到真实 TTFB 时调用（非流式不调用，handler 侧保证）；
// ms<=0 或空 uid 直接忽略。
//
// 运行态指标不持久化、不置 dirty：流式首字节每 3s 就有一次，写 dirty 会让
// state.json 变成永久脏写（每 5s 刷盘）；重启归零重新学习是可接受的取舍。
// EWMA 不按模型分桶（保持热路径轻量）：长思考模型可能抬高该号整体 EWMA，
// 这是已知取舍，由开关按需开启与因子夹取缓解。
func (p *Pool) NoteLatency(uid string, ms int64) {
	if uid == "" || ms <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.byUID[uid]
	if !ok {
		return
	}
	v := float64(ms)
	if e.latencySamples < 1 || e.latencyEwmaMs <= 0 {
		e.latencyEwmaMs = v
	} else {
		e.latencyEwmaMs = latencyEwmaAlpha*v + (1-latencyEwmaAlpha)*e.latencyEwmaMs
	}
	e.latencySamples++
}

// latencyRefOf 计算候选集合的延迟基准中位数：取有观测样本（samples>=1 且
// ewma>0）的候选延迟排序取中位数；有效样本账号不足 2 个（没有可比基准）返回 0
// （本批不做延迟调整，所有号因子均为 1.0）。调用方需已持 p.mu。
func latencyRefOf(cands []*entry) float64 {
	vals := make([]float64, 0, len(cands))
	for _, e := range cands {
		if e.latencySamples >= 1 && e.latencyEwmaMs > 0 {
			vals = append(vals, e.latencyEwmaMs)
		}
	}
	if len(vals) < 2 {
		return 0
	}
	sort.Float64s(vals)
	n := len(vals)
	if n%2 == 1 {
		return vals[n/2]
	}
	return (vals[n/2-1] + vals[n/2]) / 2
}

// latencyFactorOf 返回单个账号的延迟乘性因子：
//   - 开关关闭、无有效基准（ref<=0）、账号无观测样本 → 1.0；
//   - 快过期积分号豁免（preferExpiring 且 expiringNow）→ 1.0（优先烧完临期积分，
//     不因它慢一点就压着不烧）；
//   - 其余 f = ref / e.latencyEwmaMs，夹取到 [0.2, 2.0]：ewma==ref 的基准号因子
//     恰好 1.0，慢 2 倍 0.5，快 2 倍 2.0。
//
// 调用方需已持 p.mu。
func (p *Pool) latencyFactorOf(e *entry, ref float64, now time.Time) float64 {
	if !p.latencyAware || ref <= 0 {
		return 1.0
	}
	if e.latencySamples < 1 || e.latencyEwmaMs <= 0 {
		return 1.0
	}
	if p.preferExpiring && expiringNow(e, now) {
		return 1.0
	}
	f := ref / e.latencyEwmaMs
	if f < latencyFactorMin {
		return latencyFactorMin
	}
	if f > latencyFactorMax {
		return latencyFactorMax
	}
	return f
}
