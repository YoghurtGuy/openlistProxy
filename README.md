# MediaStreamProxy

面向 **OpenList + Emby / Jellyfin（STRM / 直链播放）** 的高性能媒体流分片预取代理网关（Go 1.22+），专为优化中国大陆客户端访问 **Google Drive** 与 **OneDrive（国际版）** 高码率视频流而设计。

---

## 核心特性

1. **OpenList 协议原生兼容**：
   - 兼容 OpenList `HMAC-SHA256` 签名校验（`?sign=<hmac>:<expire>`，支持永不过期 `expire=0` 及 `DISABLE_SIGN` 内网调试开关）。
   - 携带 `OPENLIST_TOKEN` 调用 OpenList `POST /api/fs/link`，自动缓存直链与透传请求头（如 Google Drive `Authorization: Bearer ...`），TTL 默认 `4m`，并发请求通过 `singleflight` 合并。
2. **智能路由分流（302 直连 vs 分片预取代理）**：
   - 支持基于路径前缀、上游域名、客户端地区请求头（如 `CF-IPCountry`）、请求头 `X-Proxy-Mode` 与 `?mode=direct|proxy` 动态分流。
   - **安全保护**：当上游链接需要自定义请求头（例如 Google Drive 的 `Authorization: Bearer`）时自动锁定走分片代理模式，避免 `302` 跳转导致播放器丢头报 `401`。
3. **固定分片 + Singleflight + 滑动窗口预取**：
   - 将大视频按固定块大小（默认 `8MB`）切分，任意细碎/跨块 `HTTP Range`（如 `bytes=0-1023`、跨界拼接、`bytes=-N`、`bytes=N-`）均精确映射到缓存分片并以 `206 Partial Content` 拼接返回。
   - 使用 `golang.org/x/sync/singleflight` 合并同一分片的并发回源请求，避免多线程播放器（Infuse / VidHub / Emby）触发 Google Drive `429 Rate Limit`。
   - 命中或下载第 `N` 块时异步预取 `N+1 .. N+K` 块，并基于文件 `generation` 追踪 Seek 跳转，自动丢弃过期预取队列，受单文件与全局信号量并发控制。
4. **双层混合缓存与安全淘汰**：
   - 支持 `memory`、`disk`、`hybrid`（内存 L1 + NVMe 磁盘 L2）三种模式，支持 `MAX_CACHE_SIZE` 上限控制、LRU + TTL 自动淘汰以及带引用计数保护的原子落盘。
5. **上游 HTTP/2 连接池与指数退避重试**：
   - 全局复用 HTTP/2 `http.Transport`（`DisableCompression: true` 防止压缩破坏字节偏移），对 `429`/`5xx` 执行带抖动的指数退避重试，遇 `401`/`403` 自动失效并刷新 OpenList 直链重试一次。

---

## 快速开始

### 1. 一键部署脚本（Linux + systemd，含交互式配置问答）

自动识别 `amd64` / `arm64` / `armv7` 架构、校验 SHA256、交互式生成 `/etc/mediaproxy/config.yaml` 并注册启用 `systemd` 服务：

```bash
curl -fsSL https://raw.githubusercontent.com/YoghurtGuy/openlistProxy/main/deploy/install.sh | sudo bash
```

升级（保留现有配置）与卸载：

```bash
# 更新到最新版本
curl -fsSL https://raw.githubusercontent.com/YoghurtGuy/openlistProxy/main/deploy/install.sh | sudo bash -s -- --update

# 卸载服务
curl -fsSL https://raw.githubusercontent.com/YoghurtGuy/openlistProxy/main/deploy/install.sh | sudo bash -s -- --uninstall
```

如需在国内服务器使用镜像加速下载或无交互静默安装，可传 `--mirror` 与 `-y`：

```bash
OPENLIST_URL="http://127.0.0.1:5244" OPENLIST_TOKEN="your-openlist-token" \
  curl -fsSL https://raw.githubusercontent.com/YoghurtGuy/openlistProxy/main/deploy/install.sh | \
  sudo -E bash -s -- -y --mirror https://ghfast.top/
```

### 2. 手动下载预编译二进制（Linux `amd64` / `arm64` / `armv7`）

GitHub Actions 会在每次推送 `v*` 标签（如 `v0.1.0`）时自动运行测试并发布 Linux 预编译包：

- `mediastreamproxy_<version>_linux_amd64.tar.gz`（x86_64 服务器 / 软路由）
- `mediastreamproxy_<version>_linux_arm64.tar.gz`（ARM64 服务器 / 树莓派 4/5 / NAS）
- `mediastreamproxy_<version>_linux_armv7.tar.gz`（32 位 ARMv7 设备）

前往 [Releases](https://github.com/YoghurtGuy/openlistProxy/releases) 下载对应架构压缩包并解压即可：

```bash
tar -xzf mediastreamproxy_v0.1.0_linux_amd64.tar.gz
./mediastreamproxy -version
./mediastreamproxy -config config.example.yaml
```

如需手动触发新版本发布，推送语义化标签即可：

```bash
git tag -a v0.1.1 -m "Release v0.1.1"
git push origin v0.1.1
```

### 3. 从源码编译运行（Go 1.22+）

```bash
go mod tidy
go build -o mediastreamproxy ./cmd/server

cp configs/config.example.yaml config.yaml
# 编辑 config.yaml 中的 openlist.url 与 openlist.token
./mediastreamproxy -config config.yaml
```

### 4. Docker Compose 部署

```bash
cd deploy
export OPENLIST_TOKEN="your-openlist-admin-token"
docker compose up -d --build
```

### 5. Systemd 手动部署

```bash
sudo useradd -r -s /sbin/nologin mediaproxy || true
sudo mkdir -p /etc/mediaproxy /var/cache/mediaproxy
sudo chown -R mediaproxy:mediaproxy /var/cache/mediaproxy
sudo cp mediastreamproxy /usr/local/bin/mediastreamproxy
sudo cp configs/config.example.yaml /etc/mediaproxy/config.yaml
sudo cp deploy/mediastreamproxy.service /etc/systemd/system/mediastreamproxy.service
sudo systemctl daemon-reload
sudo systemctl enable --now mediastreamproxy
```

---

## OpenList 后台联动配置

1. **获取 `OPENLIST_TOKEN`**：
   - 登录 OpenList 管理后台 -> **设置 -> 其他 -> 令牌（Token）**，复制管理员 Token 填入 `openlist.token`（同时也是默认的 HMAC 签名密钥）。
2. **配置存储下载代理 URL（`DownProxyURL`）**：
   - 进入 OpenList 管理后台 -> **存储** -> 编辑你的 **Google Drive** 或 **OneDrive** 挂载：
     - **下载代理 URL（DownProxyURL）**：填写 `https://stream.example.com/proxy`（或本机地址 `http://127.0.0.1:8080/proxy`）。
     - **启用签名（SignAll / 禁用代理签名 = 关）**：OpenList 生成链接时会自动拼接 `?sign=<signature>`，MediaStreamProxy 使用同一个 `OPENLIST_TOKEN` 完成验签。
     - **Web 代理 / 启用代理**：若希望 OpenList `/d/` 与 `/p/` 全部引导到 MediaStreamProxy，可开启存储的 **Web 代理** 或在 `DownProxyURL` 中直接配置上述地址；如果仅搭配 STRM 文件，Emby/Jellyfin 直接请求 `https://stream.example.com/proxy/<文件路径>?sign=...` 即可（内网可信环境也可设置 `DISABLE_SIGN=true` 免签访问）。

---

## 反向代理配置示例

> **重要提示**：媒体流分片代理必须关闭反向代理缓冲并设置足够长的读取超时，否则会导致首帧卡顿或拖拽失败。

### Nginx

```nginx
server {
    listen 443 ssl http2;
    server_name stream.example.com;

    # ssl_certificate ...;
    # ssl_certificate_key ...;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;

        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header Range $http_range;
        proxy_set_header If-Range $http_if_range;
        # 若通过 Cloudflare 接入并按地区分流，透传国家头：
        proxy_set_header CF-IPCountry $http_cf_ipcountry;

        proxy_buffering off;
        proxy_request_buffering off;
        proxy_read_timeout 3600s;
        proxy_send_timeout 3600s;
    }
}
```

### Caddy

```caddyfile
stream.example.com {
    reverse_proxy 127.0.0.1:8080 {
        flush_interval -1
        transport http {
            read_timeout 1h
            write_timeout 1h
        }
    }
}
```

---

## 环境变量覆盖说明

所有核心参数均可通过环境变量覆盖 YAML 配置：

| 环境变量 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | HTTP 监听地址 | `:8080` |
| `PROXY_PREFIX` | 代理路由前缀 | `/proxy` |
| `OPENLIST_URL` | OpenList 主服务地址 | `http://127.0.0.1:5244` |
| `OPENLIST_TOKEN` | OpenList 管理员 Token | `""` |
| `SIGN_SECRET` | 验签密钥（默认同 `OPENLIST_TOKEN`） | `""` |
| `DISABLE_SIGN` | 是否关闭签名校验 | `false` |
| `LINK_CACHE_TTL` | `/api/fs/link` 缓存时间 | `4m` |
| `DEFAULT_ROUTING_MODE` | 默认路由模式（`proxy` / `direct`） | `proxy` |
| `CACHE_MODE` | 缓存模式（`disk` / `memory` / `hybrid`） | `disk` |
| `CACHE_DIR` | 磁盘缓存目录 | `/var/cache/mediaproxy` |
| `MAX_CACHE_SIZE` | 磁盘缓存容量上限 | `20GB` |
| `MAX_MEMORY_CACHE_SIZE` | 内存（或 L1）缓存上限 | `512MB` |
| `CACHE_TTL` | 分片缓存有效期 | `24h` |
| `CHUNK_SIZE` | 固定分片大小 | `8MB` |
| `PREFETCH_WINDOW` | 滑动预取窗口分片数 `K` | `3` |
| `PREFETCH_CONCURRENCY` | 全局预取并发 Worker 数 | `8` |
| `PREFETCH_PER_FILE_CONCURRENCY` | 单文件预取并发数 | `2` |
| `MAX_UPSTREAM_CONCURRENCY` | 全局最大上游回源并发数 | `32` |
| `LOG_LEVEL` / `LOG_FORMAT` | 日志级别与格式（`text` / `json`） | `info` / `text` |

---

## 可观测性接口

- `GET /healthz`：健康检查（返回 `{"status":"ok","uptime_seconds":...}`）。
- `GET /metrics`：实时 JSON 指标，包含 `cache_hit_rate`、`cache_bytes_used`、`cache_evictions`、`singleflight_coalesced`、`upstream_active_fetches`、`prefetch_queue_depth`、`prefetch_completed`、`upstream_retries_total` 等。
