# 常用指令：Qwen3-32B / QPS=2

以下命令在仓库根目录、海光 DTK + vLLM 环境执行。服务、eBPF、客户端和分析分别运行；工具不替你发请求。多卡配置是示例，首次建议先跑单卡自动验收。

## 0. 首次安装或更新依赖

```bash
pip install -e .
make -j4
```

单卡自动验收（会启动和停止服务、发送请求，使用新的 session 目录）：

```bash
python benchmarks/validate.py --model /model --gpu 3 \
  --session bench_results/hcu-check --prompts 4 --input-len 32 --output-len 8 \
  --gpu-memory-utilization 0.15
```

`/model` 替换成实际模型路径。默认开启 eBPF；仅验证 Python 和 ROCTracer 可加 `--ebpf off`。`validation.json` 中的 `marker_dispatches` 按请求计数，多个请求可共享一个批次。自动验收按 `dispatch_key` 从原始 Marker 复算起止边界，出现 Worker 或 Scheduler 回退即失败。原始数据在 `events.log`，采集器在服务就绪后才开启设备记录。

之后使用 `de-latency`。未注册 console 命令时可使用 `python -m de_latency` 替代。每个终端都使用同一个 Python 环境。

## 1. 插桩服务：终端 A

在 `-- MODEL` 前指定 `--capture-mode request|operator|full`，也可用 `DE_LATENCY_CAPTURE_MODE` 设置默认值。优先级为命令行 > 环境变量 > `operator`。`serve` 和 `benchmarks/validate.py` 由模式统一选择活动域，不继承底层 `TRACER_CUPTI_ACTIVITY_KINDS` 过滤。`manifest.json` 中的 `capture_mode` 是启动模式；控制接口的 `status` 和 `cupti_off.json` 返回当前或结束模式。

```bash
# 默认 operator：保留普通算子、HIP 调用、设备内存活动和 Marker，关闭 HSA API
python -m de_latency serve --session bench_results/ops --gpu 0 -- /model
# 仅请求标记：在上面的 -- 前添加 --capture-mode request
# 另采 HSA API：在上面的 -- 前添加 --capture-mode full

# 按 PID 切换（socket 路径取自当前 session）
python -m de_latency.runtime.cupti_cli --socket-path "$SOCKET" capture-mode full
# 按 session 切换所有已发现的设备进程并查看状态
python -m de_latency.runtime.control_cli status --tool roctracer \
  --state-file bench_results/ops/control.state --capture-mode operator
```

运行中切换会先同步设备、结束上一段采集再重新启用。建议在两轮请求之间切换，避免跨切换点的请求缺少边界。停止状态下切换只更新配置。

单卡 PIECEWISE 长负载可在启动服务前设置以下缓冲参数。这是 Qwen3-0.6B、1024 入 / 16 出、并发 6、1000 请求含 HSA 的实测配置，队列按记录数计，多进程可能占用数 GB 主机内存。镜像中的 `msgspec` 用于加速 Collector 解码，未安装时回退到标准库。

```bash
export TRACER_RING_RECORDS=4194304 TRACER_ZMQ_SNDHWM=3000000
export TRACER_ZMQ_RCVHWM=12000000 TRACER_ZMQ_LINGER_MS=115000
```

DTK 26.04 的 Graph 回放记录可能返回乱码名称。工具在单流捕获时记录 HIP launch 的名称和几何参数，在正常停止时按 `hipGraphLaunch` 关联 ID 和设备开始时间排序，数量相同才按捕获顺序赋名。时间来自设备 Activity。多流、动态图更新等不保证顺序，无法匹配的记录保留为 `unresolved_graph_kernel`。请等服务排空后查看 `cupti.log` 中的 `graph launches`、`unresolved`，以及 `cupti_off.json` 的丢弃计数和 `events.log.stats.json` 的无效事件计数。扩容只能吸收有限积压，持续高负载需按实际吞吐量调整采集时长。

先确认 GPU 可用、8000 端口没有旧服务。`bench_results/qps2-01` 必须不存在，重复实验请修改 session 名称；不能复用已有的 `bench_results/qps2`。

```bash
de-latency serve --session bench_results/qps2-01 --gpu 0,1,2,3 -- \
  ~/models/Qwen3-32B \
  --served-model-name qwen3-32b \
  --host 127.0.0.1 \
  --port 8000 \
  --dtype bfloat16 \
  --tensor-parallel-size 2 \
  --pipeline-parallel-size 2 \
  --max-model-len 8192 \
  --max-num-seqs 32 \
  --max-num-batched-tokens 2048 \
  --enable-chunked-prefill \
  --no-enable-prefix-caching
```

默认开启 Python hooks 和 ROCTracer 全量活动输出（保留查询过滤规则），collector 自动启动。等 `[de-latency] READY` 后再发请求。不需要 export；`--` 后的服务参数原样透传。

若需要关闭组件，在 `--` **之前**加 `--python off` 或 `--roctracer off`。关闭组件会失去相应来源，影响完整逐请求归因。导出概览不需要关闭任何采集源。

## 2. 可选：独立 eBPF，终端 B

```bash
de-latency ebpf --session bench_results/qps2-01
```

需要时仅为 monitor 请求 sudo。等 `eBPF Tracer Running` 后再执行三路实验。若不启动它，本轮只有 Python+ROCTracer，没有 eBPF OS 等待归因。

开启 Python 时，`SESSION/targets` 中数字为 Worker PID（跟踪主线程），`tid:` 为额外注册的 EngineCore 主循环、模型执行线程或 API asyncio 事件循环。按实际事件动态发现并按 TID 去重，不扫描所有 HIP 后台线程。关闭 Python 时仅扫描服务进程树的主线程。

照常执行 `de-latency analyze SESSION`，在主 `trace.json.gz` 中查看：

- `Off-CPU (eBPF)` 按角色和 TID 展示 `Sleep`、`Wakeup`、`Preempt`、`Unknown`。只有 Runnable 等待（Wakeup、Preempt）参与请求 OS Delay。新版保留 ≤5 µs 的调度事件，按 Linux 6.8 的 R+ 位识别抢占。Sleep 不区分锁、同步或 I/O。
- `trace.summary.json` 的 `cpu_threads` 按线程汇总整轮观测到的各类等待时间。可在 `ebpf.stats.json` 检查丢失情况。没有观察到切出不代表一直在做有效计算。旧日志无法补回未采集的睡眠。

## 3. 原 benchmark：终端 C

客户端脚本和负载参数不变：100 请求、输入 1024、输出 256、忽略 EOS、流式、泊松到达、seed=42。

```bash
python benchmarks/run_baseline_client.py \
  --model ~/models/Qwen3-32B \
  --qps 2 \
  --num-prompts 100 \
  --input-len 1024 \
  --output-len 256 \
  --seed 42 \
  --result-dir results/qps2
```

本轮请求全部结束后，在 **终端 A 按 Ctrl+C**，等待 serve 完全退出。ROCTracer、Python、独立 eBPF 和 collector 会按顺序停止/排空，不需要手动操作各 worker。

## 4. 分析：默认全量、默认 gzip

仅生成全量压缩时间线及数值结果：

```bash
de-latency analyze bench_results/qps2-01
```

全量之外，同时提供压缩概览（推荐日常使用这个命令）：

```bash
de-latency analyze bench_results/qps2-01 --overview
```

主要产物：

| 文件 | 内容 |
|---|---|
| `trace.json.gz` | 全量时间线；完整保留导出事件和字段，真正 gzip 压缩 |
| `trace.overview.json.gz` | 可选概览；请求、worker、调度、PP、OS 和 GPU marker，省略普通 kernel/API/flow |
| `trace.compute_breakdown.json` | TTFT/TPOT 数值分解，不因视图筛选而改变 |
| `trace.summary.json` | 分析汇总 |
| `trace.alignment.json` | 时钟对齐调试视图 |
| `trace.compute_breakdown_requests/index.html` | 逐请求图表 |

小型数值 sidecar 保持普通 JSON，方便读取和比较。两个 `.json.gz` 时间线都可拖入 Perfetto；全量 gzip 的事件数没有减少，浏览器仍可能需要大量内存。概览只过滤显示，不改变采集模式。

## 5. 已有大文件：只补概览，不重新分析日志

对已有的 `bench_results/qps2`：

```bash
de-latency overview bench_results/qps2
```

优先读取 `trace.json.gz`，没有则读取旧的 `trace.json`，流式生成 `trace.overview.json.gz`。源文件、`events.log`、数值结果和图表不动。

也可直接指定文件或自定义输出：

```bash
de-latency overview bench_results/qps2/trace.json.gz \
  --output bench_results/qps2/trace.preview.json.gz
```

若确实需要未压缩 JSON（例如兼容其他工具）：

```bash
de-latency analyze bench_results/qps2-01 \
  --output bench_results/qps2-01/trace.json
```

重新导出会更新同名分析产物，但不会自动删除旧 `.json`、原始日志或采集记录。

## 6. 纯净对照：相同 benchmark、不加载插桩

先正常停止插桩服务和 eBPF，释放同一端口及 GPU。在终端 A 执行：

```bash
env -u LD_PRELOAD -u PYTHONPATH \
  DE_LATENCY_DISABLE_SITECUSTOMIZE=1 \
  HIP_VISIBLE_DEVICES=0,1,2,3 \
  vllm serve ~/models/Qwen3-32B \
    --served-model-name qwen3-32b \
    --host 127.0.0.1 \
    --port 8000 \
    --dtype bfloat16 \
    --tensor-parallel-size 2 \
    --pipeline-parallel-size 2 \
    --max-model-len 8192 \
    --max-num-seqs 32 \
    --max-num-batched-tokens 2048 \
    --enable-chunked-prefill \
    --no-enable-prefix-caching
```

服务就绪后，在另一个终端执行相同客户端，只分开存储结果：

```bash
env -u LD_PRELOAD -u PYTHONPATH \
  DE_LATENCY_DISABLE_SITECUSTOMIZE=1 \
  python benchmarks/run_baseline_client.py \
    --model ~/models/Qwen3-32B \
    --qps 2 \
    --num-prompts 100 \
    --input-len 1024 \
    --output-len 256 \
    --seed 42 \
    --result-dir results/qps2-clean
```

纯净对照不启动 collector/eBPF，也不执行工具的分析命令；直接比较客户端结果。两轮都要核对实际成功请求数、输入/输出 token 数和服务参数，不能把采集开销与不同工作负载混为一谈。
