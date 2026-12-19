# Kwrt 25.12 软件包源镜像（ramips/mt7621）

dl.openwrt.ai 上 Kwrt 25.12 中 mipsel_24kc 的 7 个软件包源 + kwrt_core
的每日镜像，目录路径与上游一致。GitHub Actions 每天 03:17（Asia/Shanghai）
从上游增量同步，索引按实际存下的 .ipk 重新生成，保证自洽。

路由器 opkg 配置（把域名换成 raw 直链即可）：

```
src/gz kwrt_core https://raw.githubusercontent.com/zxw32/openwrt/main/releases/25.12/targets/ramips/mt7621/6.12.116
src/gz kwrt_base https://raw.githubusercontent.com/zxw32/openwrt/main/releases/25.12/packages/mipsel_24kc/base
src/gz kwrt_packages https://raw.githubusercontent.com/zxw32/openwrt/main/releases/25.12/packages/mipsel_24kc/packages
src/gz kwrt_luci https://raw.githubusercontent.com/zxw32/openwrt/main/releases/25.12/packages/mipsel_24kc/luci
src/gz kwrt_routing https://raw.githubusercontent.com/zxw32/openwrt/main/releases/25.12/packages/mipsel_24kc/routing
src/gz kwrt_video https://raw.githubusercontent.com/zxw32/openwrt/main/releases/25.12/packages/mipsel_24kc/video
src/gz kwrt_kiddin9 https://raw.githubusercontent.com/zxw32/openwrt/main/releases/25.12/packages/mipsel_24kc/kiddin9
src kwrt_small_flash https://raw.githubusercontent.com/zxw32/openwrt/main/releases/25.12/packages/mipsel_24kc/small_flash
```

说明：

- 仓库约 6.4 GB，超过 GitHub 建议的 5 GB；提交按 ≤1.2 GB 分批推送，
  绕开单次推送 2 GiB 上限。历史会随每日更新增长，必要时做一次
  orphan 重写（先分批推到临时分支，再把 main 强推到该提交）。
- 同步脚本 `scripts/sync.py` 并发保持低（4），上游 Cloudflare 对
  机房 IP 限流严格，不要随意提高。
- 另一份静态镜像在 HuggingFace：zxty/openwrt（2026-12-19 快照）。
