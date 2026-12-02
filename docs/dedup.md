# 请求正文去重与压缩（`cmd/dedup`）

`cmd/dedup` 针对多轮 LLM / Agent API 请求正文高度重复（通常 95%–99% 为历史上下文与重复截图）的场景，在发送端做内容定义分块（FastCDC）+ 压缩，在接收端按块缓存重建原文，可将跨网上传流量压降 **30×–80×**。

## 两种部署形态

### 形态 A：代理出站去重（`front` ↔ `back`，配合 AnyTLS 隧道）

适用于局域网/路由器/本地机器访问海外 LLM API（如 `chatgpt.com`、`api.openai.com`、`cloudcode-pa.googleapis.com`、`daily-cloudcode-pa.googleapis.com`、`api.anthropic.com`、`api.deepseek.com` 等）：

```
客户端 ──HTTPS/HTTP──▶ front (本地/路由器) ──SOCKS5(AnyTLS)──▶ anytls-server (出口 VPS)
                                                                     │ (目标 dedup.anytls.arpa)
                                                                     ▼
                                                            back (unix socket) ──HTTPS──▶ 上游 API
```

- **拦截模式（`-domains` + `-ca-dir`）**：按 SNI 拦截指定 443 域名 TLS（要求客户端信任私有 CA）。
- **明文反向入口（`-reverse` + `-reverse-origins` + `-reverse-allow` + `-reverse-auth`）**：免改 CA、免重启，客户端将 `base_url` 指向 `http://<front>:<port>/<origin>/<path>`，由 `front` 自动转 `https://<origin>/<path>` 并与拦截模式共用同一编码器和缓存通道。详见 [去重反向入口设计](./dedup-reverse-design.md)。
- **自动回落**：`back` 不可达或不在其允许名单内时，请求自动走原代理直达上游，不中断业务。

### 形态 B：反向隧道去重（`encode` ↔ `decode`，配合 FRP / 任意 TCP 隧道）

适用于公网入口机（如 Caddy + frps）将入站大请求转发回内网源站：

```
公网客户端 ──HTTPS──▶ Caddy ──HTTP──▶ encode (公网机) ──FRP/TCP──▶ decode (内网) ──HTTP──▶ 源站服务
```

- `encode` 可选开启 `-images webp`（需带 `dedupimages,nodynamic,webpnative` 标签编译），在进入去重前自动将 Base64 PNG 截图无损缓存并转为 WebP（默认 `q85`、单请求最长等待 `-images-wait 4s`），按像素/秒估算排程；同一图片一旦首轮未转成则钉住原格式，避免破坏上游 Prompt Cache。
- `decode` 通过 `-routes <file>` 按 `Host` 分发到各内网服务，支持 `SIGHUP` 热重载。

## 协议能力（`EDG1` 与 `EDG2` 自动协商）

解码端在 `/health` 广播能力头，编码端每 5 秒探测自动协商，支持双端任意顺序滚动升级与回滚：

- `X-Edge-Dedup-H2c: 1`：优先走带 ping 心跳的明文 HTTP/2 复用连接。
- `X-Edge-Dedup-Codings: zstd`：自动解包客户端 `Content-Encoding: zstd` 请求体（如 Codex Desktop）后再做截图转码与分块去重，解码端按原编码无损恢复。
- `X-Edge-Dedup-Frames: edg1,edg2`：启用 **`EDG2`** 帧协议（否则自动降级 `EDG1`）：
  - 流式 `zstd` 帧压缩（强制 `WithAllLitEntropyCompression(true)`，单遍同时压缩 JSON 与 Base64 载荷）；
  - 16 字节（128-bit）截断 SHA-256 哈希；
  - 二级配方块（Recipe：`'D'` 定义展开 / `'M'` 宏引用），消除多轮长对话 14%–20% 的重复哈希引用开销；
  - `409 Conflict` 先剔除缺失块/配方并做单次重编帧重试，避免整包明文重传。

## 构建要求

> **重要**：模块 `go.mod` 声明为 `go 1.24.0`，但 `cmd/dedup` 通过 `godebug*.go` 按编译器版本启用对应 Go 的原生 TLS 握手默认值（禁用 SHA-1、启用后量子混合密钥交换组）。生产构建建议使用 **Go 1.27+**（最低 1.26+），避免退回旧指纹。

### 1. 纯 Go 构建（`front` / `back` / 不含 WebP 转码的 `encode` & `decode`）

```bash
export GOTOOLCHAIN=go1.27.2
# x86_64 服务端 / Linux 机器
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
  go build -mod=readonly -trimpath -buildvcs=false -ldflags='-s -w' -o anytls-dedup ./cmd/dedup

# ARM64 路由器（OpenWrt 等）
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
  go build -mod=readonly -trimpath -buildvcs=false -ldflags='-s -w' -o stargate-dedup ./cmd/dedup
```

验证工具链指纹未降级（输出中不应出现 `tlssha1=1` 等 Go 1.24 降级项）：

```bash
go version -m ./anytls-dedup | grep -E 'anytls-dedup:|DefaultGODEBUG'
```

### 2. 带原生 `libwebp` 的静态构建（`encode -images webp`）

需要本机安装 `gcc` 与静态 libc，将仓内 `internal/webpnative`（libwebp 1.6.0）静态编入，保证多入口同图逐字节一致：

```bash
export GOTOOLCHAIN=go1.27.2
CGO_ENABLED=1 go build \
  -tags dedupimages,nodynamic,webpnative,netgo,osusergo \
  -trimpath -buildvcs=false \
  -ldflags '-s -w -linkmode external -extldflags "-static"' \
  -o edge-dedup ./cmd/dedup
```

## 快速启动示例

### 形态 A：海外 VPS 一键安装 `anytls-server` + `anytls-dedup back`

```bash
curl -fsSL https://raw.githubusercontent.com/zji996/anytls-go/zji-dev/scripts/bootstrap-anytls-server.sh \
  | sudo bash -s -- install --non-interactive
```

域名白名单位于 `/etc/anytls/dedup-domains`（每行一个域名，`systemctl reload anytls-dedup` 热重载不清空缓存）；缓存与内存参数位于 `/etc/anytls/dedup.env`。

本地或内网机器运行 `front`（经本地 `anytls-client` 或 `sing-box` 的 SOCKS5 入口）：

```bash
# 生成私有 CA（仅首次，供 -domains TLS 拦截使用）
./anytls-dedup init-ca -dir ./ca

# 启动 front（同时开启反向明文入口 -reverse 可免装 CA）
./anytls-dedup front \
  -listen 127.0.0.1:10860 \
  -via socks5://127.0.0.1:10808 \
  -admin 127.0.0.1:10862 \
  -ca-dir ./ca \
  -domains chatgpt.com,api.openai.com,cloudcode-pa.googleapis.com,daily-cloudcode-pa.googleapis.com \
  -index-mib 1380 \
  -inflight-mib 128 \
  -zstd-window-kib 512
```

### 形态 B：反向隧道 `encode` ↔ `decode`

```bash
# 1. 内网先启动解码端
./edge-dedup decode \
  -listen 127.0.0.1:11056 \
  -routes ./routes.txt \
  -cache-mib 4096 \
  -max-body-mib 64 \
  -admin unix:/run/edge-dedup/decode.sock

# 2. 公网入口再启动编码端（经隧道指向解码端）
./edge-dedup encode \
  -listen 127.0.0.1:10156 \
  -upstream http://127.0.0.1:10058 \
  -index-mib 3584 \
  -max-body-mib 64 \
  -images webp \
  -images-wait 4s \
  -zstd-window-kib 2048 \
  -admin unix:/run/edge-dedup/encode.sock
```

`routes.txt` 格式（每行一条，`SIGHUP` 热重载）：

```text
api.example.com http://127.0.0.1:11000
```

## 容量配比与滚动升级原则

1. **严格维持 `index-mib <= 0.90 × cache-mib`**：编码端索引只存 16B 哈希与长度（约占 `index-mib` 的 `1/48` 实际内存），解码端存实际块字节（约占 `cache-mib * 1.25 + inflight-mib + 64 MiB`）。
2. **推荐内存档位**：
   - 出口 VPS（4 GiB RAM）：`cache-mib=1536`，`inflight-mib=192`，`memory-mib=2176`，systemd `MemoryMax=2368M`；对应前端 `index-mib=1380`。
   - 高配内网解码机（≥16 GiB RAM）：`cache-mib=4096`，systemd `MemoryMax=6G`；对应公网编码端 `index-mib=3584`（`MemoryMax=1500M`）。
   - 小内存 ARM 路由器（1 GiB RAM）：`front` 自动 `GOMAXPROCS=1`，使用 `-zstd-window-kib 512`（约 3 MiB 压缩池开销），`-memory-mib 220~240`。
3. **升级/扩容顺序**：**永远先升级/扩容解码端（`back` / `decode`），确认 `/health` 广播 `X-Edge-Dedup-Frames: edg1,edg2` 后，再升级/扩容编码端（`front` / `encode`）**。

## 验收与可观测性

访问编码端或解码端的 `GET /stats`（`curl http://127.0.0.1:10862/stats` 或 `--unix-socket`）：

- `edg2_ok: true` / `zstd_ok: true`：确认已协商启用 `EDG2` 与 `zstd` 解包去重；
- `ratio`、`original_bytes`、`sent_bytes`、`ref_bytes`：整体去重压缩倍率与节省字节；
- `by_host`：按域名统计的 `framed`、`original_bytes`、`sent_bytes`、`ref_bytes`、`plain_bytes`（上限 64 个合法域名，溢出归入 `_other`）；
- `plain_reasons` / `plain_chunked_bytes` / `plain_coding_bytes`：排查未命中去重的透传原因；
- `images`（启用 `-images webp` 时）：核对 `replaced_bytes`、`replaced_webp_bytes`、`shed`、`late`、`rate_mpix_s`、`wait_ms`。
