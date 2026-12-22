# Docker 部署

一个容器完成接收行情、每 5 分钟存一期快照、提供 `/orderflow/v1/context`。内存约 20 MB，1 核 1G 的机器够用。
镜像是 `linux/amd64`，由 GitHub Actions 构建；ARM 机器把下面的 `up -d` 换成 `up -d --build`，在本机构建。

## 1. 准备 API key

```bash
git clone https://github.com/Seranor/order-flow-rs.git && cd order-flow-rs/deploy
mkdir -p keys && umask 077
openssl rand -hex 32 > ~/orderflow-api-key.txt
echo "trader $(tr -d '\n' < ~/orderflow-api-key.txt | sha256sum | cut -d' ' -f1)" >> keys/keys.sha256
chmod 755 keys && chmod 644 keys/keys.sha256
```

原文在 `~/orderflow-api-key.txt`，交给调用方；服务器只需要 `keys.sha256` 里的哈希。
每个调用方一行，删掉那一行，对应的 key 立即失效，不用重启。

## 2. 启动

```bash
docker compose up -d
docker compose ps        # STATUS 应为 healthy
curl -s -H "X-API-Key: $(cat ~/orderflow-api-key.txt)" http://127.0.0.1:3333/orderflow/v1/health
```

第一期快照在下一个 5 分钟整点之后 20 秒写入，之前 `context` 返回 503。
启动后的第一期覆盖不满 5 分钟，`coveredS` 会偏小；60 分钟窗口要 1 小时后才完整。

端口只开在本机。`/mcp` 没有鉴权，不要直接对公网开放。

## 3. HTTPS

调用方要求 HTTPS 时，用自带的 Caddy，证书自动申请和续期：

1. 准备一个指向本机的域名。没有域名可以用 `<IP 用短横线连接>.sslip.io`，例如 `203-0-113-7.sslip.io`。
2. 防火墙放行 443，并确认没有别的程序占用。
3. 写配置并启动：

```bash
echo 'ORDERFLOW_DOMAIN=203-0-113-7.sslip.io' > .env
docker compose --profile https up -d
```

公网只能访问 `https://<域名>/orderflow/*`。调用方填根地址 `https://<域名>`。

机器上已有 nginx 等反向代理时，不用 Caddy，把 `/orderflow/` 转发到 `127.0.0.1:3333` 即可。

## 4. 沿用原来的历史数据（可选）

快照表与原 Python 采集程序相同，可以直接使用它的 `orderflow.db`。先停掉原采集程序再复制：

```bash
docker compose up --no-start
docker compose cp /path/to/orderflow.db order-flow:/data/orderflow.db
docker compose run --rm --user root --entrypoint chown order-flow orderflow /data/orderflow.db
docker compose up -d
```

## 日常操作

| 操作 | 命令 |
|---|---|
| 看日志 | `docker compose logs -f order-flow` |
| 更新 | `docker compose pull && docker compose up -d` |
| 固定版本或回退 | `.env` 里写 `ORDERFLOW_TAG=0.2.0`，再 `docker compose up -d` |
| 备份数据库 | `docker compose exec order-flow cat /data/orderflow.db > backup.db`（先 `docker compose stop` 更稳妥） |

默认使用 `main` 标签，即主分支最新构建；正式使用建议固定到某个版本号。
快照不会自动清理，一年约 0.1 GB。

## 只用二进制文件

不用 Docker 时，从 [Releases](https://github.com/Seranor/order-flow-rs/releases) 下载对应平台的压缩包：

```bash
./order-flow-rs --host 127.0.0.1 --port 3333 --db orderflow.db --keys keys.sha256
```
