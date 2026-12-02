# SkyWalking 链路追踪接入说明

本项目接入 SkyWalking 用于本地学习和排查：查看接口 QPS / 响应时间 / 错误率、服务拓扑，以及包含 MySQL、Redis（Lettuce / Redisson）、Kafka 的调用链瀑布图。

| 组件 | 说明 |
|---|---|
| `compose.skywalking.yaml` | OAP（H2 内存存储）+ UI，并给 compose 中的 `app` 容器挂载 agent |
| `skywalking-agent/` | Java agent 9.8.0，本地下载，已加入 `.gitignore` |
| `.run/HmDianPingApplication (SkyWalking).run.xml` | IDEA 运行配置，已带 `-javaagent` 参数 |
| `logback-spring.xml` + `apm-toolkit-logback-1.x` | 日志中输出 traceId（`[TID:xxx]`） |

## 1. 下载 agent（首次）

从 Apache 官方或清华镜像下载 `apache-skywalking-java-agent-9.8.0.tgz`，校验 SHA512 后解压，把其中的 `skywalking-agent/` 目录放到项目根目录：

```
https://mirrors.tuna.tsinghua.edu.cn/apache/skywalking/java-agent/9.8.0/apache-skywalking-java-agent-9.8.0.tgz
https://dlcdn.apache.org/skywalking/java-agent/9.8.0/apache-skywalking-java-agent-9.8.0.tgz.sha512
```

## 2. 启动

**方式 A：应用在 IDEA 中运行**

```bash
docker compose up -d mysql redis-node-1 kafka          # 依赖（按需）
docker compose -f compose.yaml -f compose.skywalking.yaml up -d oap ui
```

在 IDEA 中选择运行配置 **HmDianPingApplication (SkyWalking)** 启动。

**方式 B：全部在 Docker 中运行**

```bash
docker compose -f compose.yaml -f compose.skywalking.yaml up -d --build
```

## 3. 查看

打开 http://localhost:8080 ，调用几次接口后：

- **General Service → Services → hm-dianping**：接口维度的 QPS、响应时间（P50/P90/P99）、成功率，以及 JVM 指标
- **Topology**：hm-dianping → MySQL / Redis / Kafka 的调用关系
- **Trace**：按耗时筛选慢请求，点开即为瀑布图
- 应用日志中的 `[TID:xxx]` 可以复制到 Trace 页面搜索对应调用链

## 4. 已知限制

- `/actuator/**`（Prometheus 抓取）已通过 trace-ignore 插件忽略，本地需两步（`skywalking-agent/` 未入库，重新下载 agent 后要重做）：
  1. 把 `optional-plugins/apm-trace-ignore-plugin-*.jar` 复制到 `plugins/`；
  2. 新建 `config/apm-trace-ignore-plugin.config`，内容为 `trace.ignore_path=${SW_AGENT_TRACE_IGNORE_PATH:GET:/actuator/**}`，否则插件启动时报 `Fail to load ignore config file`。

  匹配规则必须带 HTTP 方法前缀（9.x 的 endpoint 名形如 `GET:/actuator/prometheus`），写成 `/actuator/**` 不生效。运行配置和 compose 已带 `-Dskywalking.trace.ignore_path=GET:/actuator/**`。
- 业务方法默认不生成 span，瀑布图中的“空白”即为业务代码自身耗时；需要时在方法上加 `@Trace`（`apm-toolkit-trace`）。
- Caffeine 本地缓存不可见：项目使用 Caffeine 2.x，SkyWalking 的 Caffeine 插件仅支持 3.x。
- H2 存储重启后数据清空；OAP 首次启动约需 1 分钟。

## 5. 排查练习

| 制造故障 | 预期现象 |
|---|---|
| 清空 Redis 后压测商户查询 | MySQL span 激增，接口 RT 上升 |
| 删除商户表的某个索引 | 对应 SQL span 明显变长 |
| 在 Service 方法中 `Thread.sleep(500)` | 瀑布图出现 500ms 空白 |
| 停掉 Kafka 后秒杀下单 | Kafka span 报错，错误率上升 |
