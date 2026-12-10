#!/usr/bin/env python3
"""分析 prompt_sample 采样，回答「压缩大前缀还是稳定化前缀」。

用法：
    python3 analyze_prompt_samples.py [样本目录]

样本由网关 config.prompt_sample 生成（prefix-miss-YYYY-MM-DD.jsonl）。
输出三件事：
  1. 重复字节占比 → 无损规则压缩能省多少（压缩率上限）；
  2. 开头动态段占比 → 有多少前缀天生不可复用（该做稳定化，不是压缩）；
  3. system / tools / 正文的结构占比 → 冗余到底在哪。

只用标准库；字节比例近似 token 比例（同语言内误差可接受）。
"""
import json
import os
import sys
from collections import Counter, defaultdict

DEFAULT_DIR = "/opt/wb2api/data/prompt-samples"


def load(dir_path):
    rows = []
    for name in sorted(os.listdir(dir_path)):
        if not name.startswith("prefix-miss-") or not name.endswith(".jsonl"):
            continue
        with open(os.path.join(dir_path, name), "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    return rows


def pct(a, b):
    return 0.0 if b <= 0 else a * 100.0 / b


def main():
    dir_path = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DIR
    if not os.path.isdir(dir_path):
        print("样本目录不存在：%s" % dir_path)
        print("（config.prompt_sample.enabled=true 后，出现「整段未命中 + prompt>=阈值」的请求才会建目录）")
        return 1
    rows = load(dir_path)
    if not rows:
        print("目录存在但还没有样本：%s" % dir_path)
        return 1

    n = len(rows)
    times = [r.get("time", "") for r in rows if r.get("time")]
    prompt_tokens = sum(int(r.get("prompt_tokens") or 0) for r in rows)
    content = sum(int((r.get("stats") or {}).get("content_bytes") or 0) for r in rows)
    dup = sum(int((r.get("stats") or {}).get("duplicate_bytes") or 0) for r in rows)
    system = sum(int((r.get("stats") or {}).get("system_bytes") or 0) for r in rows)
    tools = sum(int((r.get("stats") or {}).get("tool_defs_bytes") or 0) for r in rows)
    dynamic = sum(1 for r in rows if (r.get("stats") or {}).get("dynamic_head"))
    truncated = sum(1 for r in rows if r.get("body_truncated"))

    print("=" * 72)
    print("样本 %d 条  %s → %s" % (n, times[0][:19] if times else "-", times[-1][:19] if times else "-"))
    print("prompt token 合计 %s（均值 %.0f）  body 截断 %d 条" % (format(prompt_tokens, ","), prompt_tokens / n, truncated))
    print("=" * 72)
    print("结构占比（按字节）")
    print("  正文 content : %10s  %5.1f%%" % (format(content, ","), pct(content, content)))
    print("  系统 system  : %10s  %5.1f%%" % (format(system, ","), pct(system, content)))
    print("  工具 tools   : %10s  %5.1f%%" % (format(tools, ","), pct(tools, content)))
    print()
    print("压缩潜力（无损去重上限）")
    print("  重复字节 %s / 正文 %s = %.1f%%" % (format(dup, ","), format(content, ","), pct(dup, content)))
    print()
    print("前缀稳定化信号")
    print("  开头含动态段（时间戳/UUID/日期）: %d/%d = %.0f%%" % (dynamic, n, pct(dynamic, n)))
    print()

    by_acct = defaultdict(lambda: [0, 0, 0, 0, 0])  # n, prompt, dup, dynamic, content
    by_model = Counter()
    for r in rows:
        st = r.get("stats") or {}
        key = r.get("account") or "-"
        by_acct[key][0] += 1
        by_acct[key][1] += int(r.get("prompt_tokens") or 0)
        by_acct[key][2] += int(st.get("duplicate_bytes") or 0)
        by_acct[key][3] += 1 if st.get("dynamic_head") else 0
        by_acct[key][4] += int(st.get("content_bytes") or 0)
        by_model[r.get("model") or "-"] += 1
    print("按账号")
    for key, (cnt, pt, dp, dy, ct) in sorted(by_acct.items(), key=lambda kv: -kv[1][1]):
        print("  %-22s n=%-3d prompt=%-10s 重复/正文=%4.1f%% 动态头=%d/%d" % (
            key, cnt, format(pt, ","), pct(dp, ct), dy, cnt))
    print()
    print("按模型:", dict(by_model))
    print()

    print("=" * 72)
    print("结论")
    dup_ratio = pct(dup, content)
    dyn_ratio = pct(dynamic, n)
    if dyn_ratio >= 30:
        print("  → 动态段占比 %.0f%%：**先做前缀稳定化**（把开头的时间戳/UUID 挪到末尾或剔除），" % dyn_ratio)
        print("    命中率 0%→90%+ 的收益远大于压缩；压缩救不了每次都变的前缀。")
    if dup_ratio >= 10:
        print("  → 重复字节 %.1f%%：无损规则压缩（重复块去重）值得做，预计省 %.1f%% 的 prompt token。" % (dup_ratio, dup_ratio))
    if dup_ratio < 10 and dyn_ratio < 30:
        print("  → 重复率 %.1f%%、动态头 %.0f%%：压缩收益有限，优先级低于「让客户端复用前缀」。" % (dup_ratio, dyn_ratio))
    print()
    print("开头样例（人工确认动态段长什么样）")
    for r in rows[:5]:
        head = (r.get("stats") or {}).get("head_preview") or ""
        print("  - %s | %s" % (r.get("time", "")[11:19], head[:120].replace("\n", " ")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
