# 宿主调试台与模块管理

控制台供受信管理员使用，可以查看完整配置，包括仅允许 SelfModule 读取的项；配置写入使用宿主绑定的 `/user/admin` 来源，按声明的 writers 鉴权。

调试台展示模块实时状态、在途任务、声明依赖关系、配置表内容和滚动运行日志，并提供本地包加载、重载和卸载入口。运行时仍是状态权威，WebUI 是可选的宿主适配层。

## 1. 边界

采用独立 `forest-webui` crate，由 CLI 显式启用，与调度器运行在同一宿主进程。该 crate 提供静态页面、认证、HTTP 与 SSE；运行时提供独立的观测、模块管理和 ACL 配置写入能力，不依赖前端、Mermaid 或 HTTP 服务端。

```mermaid
flowchart LR
    Browser[浏览器调试台] --> Web[forest-webui]
    Web --> Inspector[受限 Inspector]
    Inspector --> Directory[调度目录与已发布声明]
    Inspector --> Store[SQLite 只读事务]
    Directory --> Snapshot[不可变运行快照]
    Snapshot --> Web
    Web --> Writer[绑定来源的 ConfigWriter]
    Writer --> ACL[已发布配置 ACL]
    Writer --> Set[共用 set 路径]
    Set --> Store
```

Web 层持有三个由宿主显式授予的独立能力：Inspector 只读观测，ModuleManager 执行包读取、依赖规划及装卸，ConfigWriter 以绑定来源执行受 ACL 约束的配置 set。Web 层不持有完整 Scheduler、模块调用能力或可写 ConfigStore。这些句柄不传入 Wasm；宿主可经独立 `/core/control` 适配器向特定管理插件开放类型化端口，静态 callers 仍控制可调用者，见[群聊 Shell](26-group-shell.md)。本地包目录的读取、规划及装卸实现由 `forest-control::packages` 共用。

观测不执行来宾代码、不遍历来宾内存、不恢复任务。控制台连接、读取和关闭不改变模块生命周期。只有显式装卸请求可以执行生命周期代码。配置 set 只更新存储值，不执行来宾或自动重载。模块自带 UI 和 Agent 页面另行设计。

## 2. 权限

宿主明确启用全配置调试能力，管理员通过独立控制台认证后才能访问数据。此能力不由 Token 路径名授予，不修改 AclTable::check，也不将管理员映射成每个模块的 SelfModule。

| 入口 | 权限语义 |
|---|---|
| Wasm 配置 get/set/reset | 原有真实来源、静态 ACL 与阶段限制 |
| 普通代用户配置入口 | 原有用户来源与逐项 ACL |
| 宿主调试台 | 明确授予的完整配置只读观测能力 |
| 管理端配置 set | `/user/admin` 来源，逐项检查当前已发布配置 ACL 的 writers，校验 Schema 后原子写入 |

控制台采用单个宿主管理口令和会话。口令由宿主启动配置提供；认证后用同源 HttpOnly 会话 Cookie 访问 HTTP/SSE。监听地址由 `--webui` 指定。

运行状态、配置读取和写入、本地包列表和模块管理均置于认证边界内。静态资源不嵌入运行数据；数据响应不缓存。配置写入与模块管理请求和登录一样检查同源。管理端口不提供任意模块调用。

CLI 在创建控制台时授予 `scheduler.config_writer("/user/admin")`；来源不接受浏览器参数，也不因目标对象变化而改成 SelfModule。不存在已发布声明或 writers 不匹配时拒绝写入，包括仅有落盘数据、没有加载模块的表。此令牌位于禁止模块注册的 `/user` 命名空间，不是可由插件自封的管理员标记。已接纳的写入不因随后 ACL 更新而追溯撤销，与模块宿主操作保持相同语义。

## 3. 页面

按 PC 视口设计：固定顶栏，左侧模块列表，右侧主工作区。内容区各自滚动，不把全部详情和表单纵向堆在首页。

模块侧栏与配置项列表的边界都可拖动，双击恢复默认宽度；分隔线支持左右方向键，Shift 加速，Home/End 到两端。宽度作为浏览器本地偏好保存，不写入框架配置。视口缩小时按剩余工作区约束展示宽度，不丢弃已保存偏好。配置列表默认使用紧凑宽度，不再固定占用工作区的 32%。

```text
┌ Forest · 宿主调试台     连接状态 / 最近采样时间 / 模块数量 ┐
├──────────────────┬─────────────────────────────────────┤
│ 搜索模块         │ 运行状态  |  依赖图  |  配置表         │
│ 名称 / Token     │                                     │
│ 生命周期阶段     │          当前选中的视图               │
│                  │                                     │
│ 宿主对象（可展开）│      模块详情或配置值按选择展开         │
└──────────────────┴─────────────────────────────────────┘
```

模块列表以稳定对象 Token 标识对象，名称只是辅助。可按 Token/名称和阶段筛选。原生宿主对象单独标注，不伪装成有 create/destroy 的 Wasm 模块。

宿主对象 `/core/runtime` 提供运行设置。在它的配置表中选择 `/io`，可分别编辑 HTTP 响应、WebSocket 消息与帧、受管文件读取的上限，单位 MiB，默认各 64。配置使用原有 set 路径和管理员 writers 权限校验。保存后新 HTTP 请求和文件读取立即采用新值，WebSocket 下次建连采用新值；无需重载模块。宿主设置在对象目录中标为已登记的配置，不标为仅有持久化数据。

### 3.1 运行状态

| 内容 | 来源及含义 |
|---|---|
| 对象 Token、名称、发布标记 | 已发布 Manifest |
| 生命周期 | 当前 State 的只读投影 |
| 执行实例标识、实例工件标记 | 当前实例；重载时与已发布声明分别显示 |
| Wasm SHA-256 | 当前实例实际装载并校验的工件字节 |
| 作者、仓库、许可证 | 已发布 Manifest 中的可选元信息 |
| 旧集合排队数 | 当前 Live 的各接口 FIFO |
| 下一实例排队数 | Reload/Creating 的交接队列 |
| 已占用请求名额、输入字节及上限 | 当前对象 Budget 的观测 |
| 接口与依赖 | provides、uses 和 subscriptions |
| 失败原因 | Failed 保留的诊断 |

Serving 表示对象可以接纳工作，不表示它此刻正在执行 CPU 指令。占用名额包括必要收尾，不冒充“正在运行的任务数”。原生对象的登记也不代表外部网络连接健康。

页面显示已有权威采集来源的状态和计数，不估算 CPU 百分比、Wasm 实际内存或精确执行耗时。

### 3.2 依赖图

图由已发布声明生成，明确标为“声明依赖”，不声称是实际调用轨迹：

- 模块 uses 指向目标对象：实线，标签是目标接口路径。
- 宿主事件源指向接收模块：虚线，标签是 event → 接收接口。
- Wasm 对象、原生接口对象和纯宿主事件源采用不同样式；同一宿主对象兼具两种职责时合并节点。
- ACL 主体模式不画成依赖；配置访问权限不产生装载依赖。

当前示例包应呈现：

```mermaid
flowchart LR
    Test["/module/forest-test"] -->|"uses /send_group_message"| OneBot["/module/onebot · Wasm 包"]
    OneBot -.->|"/group_message → /group_message"| Test
```

重载期间保留已发布图，详情同时显示当前实例与候选标记；新声明发布后再切换图。不能把候选边静默混入已发布依赖。

后端返回类型化节点和边，浏览器生成 Mermaid 描述。节点使用生成的 `n0` 等内部 ID，Token 仅作为转义后的标签。图采用 strict 模式与纯文本标签，节点选择由模块列表完成。参见[渲染接口](https://mermaid.js.org/config/usage)与[安全模式](https://mermaid.js.org/config/schema-docs/config-properties-securitylevel.html)。

只在节点、边或显示状态改变时更新图，不随每次计数刷新重新布局。前端资源本地打包并锁定依赖，不要求运行机器联网访问 CDN。

### 3.3 配置表

按实体 Token 选择配置表，按配置键路径筛选。列表只显示路径；完整 Schema 放在详情页的 Schema 标签中。选择某项后展示默认值、当前值，以及当前值是否等于默认值。

配置是 Forest Value，不将 Map、Variant、Tuple、Bytes 等强行压成普通 JSON 对象。使用结构树和现有规范文本展示；Bytes 首屏显示长度和短预览，完整内容按需读取。编辑控件由该条目的 Schema 生成，不按模块 Token 或字段名在宿主中硬编码 API 表单。当前值、默认值与 Schema 从同一个 Entry 读取，不把部分字段缺失包装成 Option<Entry>。

初次加载和模块切换不读取全库的所有值。配置值不进入持续状态流；默认按需读取，可显式启用当前选中项的自动刷新。较大值采用折叠和独立滚动区域，列表不携带完整值。

SQLite 中已保存但当前没有加载模块的实体仍可查看，标注为“仅持久化数据”。不因查看而加载模块、注册配置、补默认值或删除数据。Creating 尚未注册完成、实体不存在与空配置表分别表达，不将三者都显示为空表。

有写权限的条目提供“编辑”：按需读取完整值与 Schema 的表单投影。字段纵向排列，名称与输入对齐；短字符串使用单行输入，长提示词和多行内容使用大编辑区，单行输入可切换为多行。布尔量使用开关，整数使用保留位宽的十进制文本，Option 的名称只显示一次，并在值区域切换是否自定义，枚举从声明分支中选择。Record 和 Tuple 按原结构组合。

基本类型数组与可构造初始项的整数键、字符串键映射支持逐项编辑、添加和移除。整数控件从 Schema 保留位宽。复杂容器或无法构造初始控件的递归类型直接保留 Forest 文本；未知额外字段同样保留，不丢弃或补造数据。表单完整值不使用展示树的截断内容，保存操作保持原有原子 set 语义。

表单最终生成相同的 Forest 值文本，提交原有 set 接口，不引入第二条写入路径或 JavaScript 数字转换。也可点击“Forest 文本”，将当前表单草稿切换为完整文本继续编辑，支持结构键、大整数、Bytes 和 Variant。保存失败保留草稿并显示实际错误，成功后重新读取 Entry。自动刷新不会覆盖草稿；Schema 和默认值没有编辑入口。配置在 create 时读取的模块需要显式重载后使用新值，保存本身不隐式执行生命周期操作。

现有 API 设置入口如下：

| 模块 | 条目 | 表单内容 |
|---|---|---|
| `/module/openai-provider` | `/settings` | endpoint、API Key、model、multimodal、output_limit、reasoning_effort |
| `/module/openai-provider` | `/group-overrides` | 以群号为键，逐项覆盖默认模型配置 |
| `/module/qwen-vl-embedding` | `/connection` | endpoint、API Key；模型与 2048 维向量空间由插件固定 |
| `/module/deepseek-web` | `/connection` | 搜索/抓取 API 前缀、API Key |
| `/module/memory` | `/settings` | Qdrant endpoint、API Key、collection、retrieval_json |

### 3.4 运行日志

运行时提供独立的 `LogWriter` 与 `LogReader`。所有 Wasm 模块的创建、销毁由宿主记录 Debug。Trace 记录任务派发、首次挂起和正常结算，任务编号、目标接口、调用方、返回任务和耗时可用于串联日志。模块返回的 `Err` 与调度错误分别记录，trap 额外标出触发故障的任务与实例。宿主 HTTP 日志记录结果状态和耗时。

模块可用 `host::log` 补充阶段，来源固定为真实模块 Token，执行接口期间自动附加任务编号。记录只更新内存日志和通知，CLI 单独拥有 stderr 消费任务，Web 层通过 Inspector 取得 LogReader。

日志保留最近最多 2000 条、正文与来源合计最多 4 MiB，单条正文最多 16 KiB，超长文本按 UTF-8 边界截断。它是运行期间的滚动窗口，不是持久审计数据库，重启后从新日志开始。慢浏览器不建立私有积压队列，也不反向等待调度。

`GET /api/inspect/logs` 受原管理会话保护，通过 SSE 返回 `logs` 批次。批次含 cursor、reset 和 entries，每条记录含 sequence、timestamp_ms、level、source、message。SSE 的 ID 组合本次日志实例标识与序号；浏览器使用 Last-Event-ID 续接，仍在窗口内时只补发增量。旧前缀已过期或宿主已重启时发送 reset，客户端替换本地窗口，不把不同进程的相同序号混在一起。

页面提供正文/来源搜索、级别筛选、仅当前对象和自动滚动。向上翻阅会暂停跟随，点击“回到最新”恢复；筛选在本地近期窗口上执行。日志区域自行滚动，不拉长整个页面。前端同样最多保留 2000 条；离开日志页或退出登录会关闭订阅。

### 3.5 在途任务

页面打开后每秒刷新一页任务元数据，支持按目标模块过滤。待执行、等待新实例、推进中和已挂起的任务均可查看。通过 Wasm `call` 接纳的任务带有发起任务编号，点击编号可查看发起任务的输入。`send` 无返回关系。已挂起包括等待其他模块返回和等待宿主操作完成。

点击任务后才读取输入预览。调度器只共享现有输入帧，预览在宿主目录锁外解码，并复用配置表的有界值树。同一 WebUI 实例只同时解码一份预览。管理员可以显式下载完整二进制帧，`x-forest-frame` 指明帧内容是 Wasm `Invocation` 还是原生接口的 `Value`。任务结算后详情和下载接口返回 404。

## 4. 观测接口

以下为已实现的宿主 API，不进入 Wasm ABI：

| 接口 | 返回 |
|---|---|
| GET /api/inspect/snapshot | 一次完整的运行元数据快照 |
| GET /api/inspect/events | SSE，持续传输最新运行快照 |
| GET /api/inspect/tasks?object=…&offset=… | 最多 50 条在途任务元数据 |
| GET /api/inspect/tasks/{id} | 单项任务输入的有界预览 |
| GET /api/inspect/tasks/{id}/input | 单项任务的完整二进制输入帧 |
| GET /api/inspect/config-entities | SQLite 中的配置实体目录 |
| GET /api/inspect/config-keys?object=… | 指定表的键与类型信息，不加载完整值 |
| GET /api/inspect/config-entry?object=…&key=… | 指定完整 Entry |
| GET /api/inspect/config-value?object=…&key=…&value=current 或 default | 下载完整值的 Forest 文本 |
| POST /api/config/set | `{object, key, value}`；value 为完整 Forest 文本，成功返回 204 |
| GET /api/config/form?object=…&key=… | 从该条目 Schema 与完整当前值生成的表单控件树 |

完整 Entry 以 Schema、当前值、默认值、是否等于默认值和当前管理来源的 writable 呈现；树为有界展示投影，最多 256 个节点、24 层深度，字符串预览 2048 字符，Bytes 预览 32 字节。需要更多内容时下载或编辑完整原值，预览限制不修改或拒绝存储数据。

set 在运行时重查 ACL 后，进入 Wasm `config_set` 共用的写入路径，由 ConfigStore 执行原子校验与提交。未授权返回 403，Forest 文本解析失败返回 400，值不符合 Schema 返回 422；错误不改变当前值、Schema 或默认值。不提供身份字段、反射方法名、直接 SQL 或声明编辑。写请求体上限为 16 MiB，独立于模块间 ABI 帧长度，不沿用登录的小请求体限制。

对象与配置键使用查询参数并按 Token 解析，避免把任意路径形状的 Token 与 HTTP 路由层级混用。响应采用明确的 Rust 结构和枚举，不设接受任意方法名的反射入口。

实现采用 Axum 的静态资源服务和 [SSE 响应类型](https://docs.rs/axum/latest/axum/response/sse/)。浏览器的状态流与调度器 notifier 没有关系：前者观察宿主，后者向 Wasm 接纳新请求。

## 5. 快照、并发与负载

运行快照在目录短临界区中取得状态与声明引用，离开锁后进行图构建和 JSON 编码。读取过程中不持有目录锁等待 SQLite、I/O 或执行 Wasm。

目录结构与生命周期取自同一次目录读取；信号量等资源计数是同轮采样的观测，不承诺所有字段构成跨线程的全局事务快照，也不用于调度决定。

配置通过现有 ConfigStore 只读事务查询。运行目录和 SQLite 是两种权威，不建立横跨二者的伪原子快照；页面分别显示采样/读取时间。模块重载不要求暂停调度以供浏览器读取。

宿主适配层约每秒采样一次运行元数据，使用仅保留最新值的 watch 通道。慢客户端可以跳过中间样本，不积压历史，不反向阻塞调度。断线重连取得新快照，不重放所有采样记录。没有浏览器订阅时可以暂停周期采样。

配置默认只在用户选择或刷新时读取。自动刷新只作用于当前选中项，并限制为上一请求结束后再发下一请求；不将整个配置库按采样频率扫描。

## 6. 宿主集成与模块管理

`forest-runtime` 提供 Inspector 和只读快照，复用 State、Manifest、Budget 与 ConfigStore。可选的 `forest-webui` 承载认证、查询、模块管理、配置编辑及 SSE，由 CLI 挂载。Vue 页面与 Mermaid 资源随部署目录分发。

WebUI 通过宿主控制接口访问运行时，不为界面引入专用 Wasm 导出。

### 6.1 本地包与装卸入口

宿主通过 `--packages-directory` 指定包根目录，默认 `packages`。控制台通过统一的 `forest-package` 读取其直接子目录中的 `manifest.toml`，校验并解析引用的声明文件，不执行 Wasm、不缓存编译结果或维护第二份已加载目录。列表保留无效 Manifest 的具体错误；一个无关坏包不妨碍其他包加载。同一对象出现多个候选时拒绝有歧义的装载规划。

包以根目录下的目录名选择，模块身份始终来自 Manifest 的 package.id。服务器限制路径在指定根目录内；接口不接受任意宿主文件路径。查看 Manifest 展示原始 TOML，依赖预览使用已解析的声明；执行时先校验包的全部索引文件，再编译所需 Wasm。依赖顺序复用调度器的纯规划算法，执行时重新检查实际编译包和当前目录，不把预览视为预留。

| 接口 | 行为 |
|---|---|
| GET /api/modules/packages | 列出本地包、已解析 Manifest 及 TOML 原文，坏包显示错误 |
| POST /api/modules/plan | 按目录选择根包，返回依赖优先的装载顺序 |
| POST /api/modules/load | 编译根包所需闭包，交给现有 load_roots |
| POST /api/modules/reload | 指定目标对象、候选目录及 StopMode，执行现有 reload |
| POST /api/modules/unload | 指定对象及 StopMode，执行现有 unload |
| POST /api/modules/force | 显式中断初始化或升级已有停止过程 |

加载不自动重载已有模块；恢复 Failed 对象使用 load。重载必须保持目标对象身份，契约、ACL 发布和配置恢复继续使用现有调度规则。卸载仍由调度器拒绝存在静态使用者的对象，不自动级联卸载。

长操作的 HTTP 请求等待实际结算，浏览器通过原有 SSE 同时查看模块阶段和活动管理请求。管理请求提供 Preparing / Waiting / Committed 状态与整组对象；Pending 时旧模块仍 Serving，可通过取消按钮撤销。浏览器断开不取消宿主持有的请求。默认 Drain 等整组静止后才提交，候选全部初始化成功才统一开放。Force 由管理员明确选择，作用于整个管理集合；Web 层不复制可变生命周期。

管理 API 新增 POST /api/modules/reload-group（replacements 数组及 mode）、POST /api/modules/unload-group（objects 数组及 mode）和 POST /api/modules/cancel（request 标识）。单模块端点使用相同管理流程。所有端点继续使用现有管理员认证。模块阶段增加 Staged，表示旧实例已释放、等待整组创建。

页面增加本地包抽屉：选择包、查看 Manifest、预览依赖顺序并加载。模块标题区提供重载与卸载入口，操作面板明确展示目标对象、候选版本和三种停止方式。界面只保留实际状态、错误和操作标签。

## 7. 构建和使用

前端位于 `webui`，采用 Vue 3 单文件组件、TypeScript、Vite 和按需加载的 Mermaid；没有外部 CDN 或运行时 Node 服务。需要 Node 22.12+ 和 pnpm。依赖由 `pnpm-lock.yaml` 固定。

```sh
pnpm --dir webui install --frozen-lockfile
pnpm --dir webui build
```

在启动环境中设置非空的 `FOREST_WEB_PASSWORD`。例如 PowerShell：

```powershell
$env:FOREST_WEB_PASSWORD = 'your-local-console-password'
cargo run -p forest-cli --locked -- --package packages/forest-test --webui 127.0.0.1:3210
```

地址和群号均为示例，网关与令牌在 /module/onebot 的 /settings 设置。在浏览器打开 `http://127.0.0.1:3210`，仅需输入管理口令，没有用户名。WebUI 不提供默认口令；启动者必须明确设置。口令不通过命令行参数传递。`.env` 不由 CLI 自动加载，需要启动脚本或当前终端将其设置为环境变量。

| 参数 | 默认值和用途 |
|---|---|
| --webui | 不提供时不启动 HTTP 服务；提供时指定监听地址 |
| --web-password-env | FOREST_WEB_PASSWORD，读取管理口令的环境变量名 |
| --webui-assets | webui/dist，前端构建目录，分发时与程序一起携带 |
| --packages-directory | packages，WebUI 可管理的本地包根目录 |

`forest-cli` 默认编译 webui feature，但仅显式传入 `--webui` 才启用。`cargo build -p forest-cli --no-default-features` 可完全不引入 Web 服务端依赖。Rust 编译本身不要求安装 Node；启用控制台时检查前端目录并给出缺少产物的提示。

开发时先启动带 WebUI 的 Rust 宿主，再执行 `pnpm --dir webui dev`。Vite 将同源 `/api` 代理至 `127.0.0.1:3210`，不增加跨域认证协议。修改代理目标时同步修改 vite.config.ts。

## 8. 验证

`forest-webui/tests/console.rs` 通过实际 HTTP 验证匿名拒绝、口令、会话、同源限制、私有配置读取、完整值下载、无来宾执行及 SSE 关闭收尾。运行时的真实 Wasm 测试核对 Inspector 在初始化和重载后的投影。

`forest-webui/tests/management.rs` 使用真实的两份 Wasm 工件，验证仅声明预览、依赖优先装载、无关坏包隔离、身份检查、存在使用者时拒绝卸载，以及三种重载方式。同时验证管理端配置 set 的鉴权、Schema 校验、来源不可伪造、私有状态写入拒绝和大于 4 KiB 的草稿。Drain 等待期间断开 HTTP 请求后，再由 Force 完成替换；新代码返回不同实现标识，持久计数继续累加。

```sh
cargo test -p forest-config -p forest-runtime -p forest-cli -p forest-webui -p forest-onebot-module --tests --locked
pnpm --dir webui build
```

浏览器验证连接一个已运行的测试宿主，默认 `http://127.0.0.1:3210`，可用 `FOREST_CONSOLE_URL` 修改。设置 `FOREST_TEST_WEB_PASSWORD` 为该实例的管理口令后执行 `pnpm --dir webui test:e2e`；使用已安装的 Edge、一个工作进程，不发送群消息。覆盖登录、实时采样、SVG 标签、配置查看、下载、登出及 1280×720 桌面布局；模块管理用例会对 forest-test 执行重载、卸载和重新加载，并核对实例替换及计数保留。截图输出到已忽略的 `webui/test-results`。

运行 Agent 包的实例可单独执行 `pnpm --dir webui exec playwright test tests/configuration.spec.ts`，同样通过上述环境变量指定地址和口令。它验证提示词编辑、Schema 错误保留草稿、私有状态无写入口及桌面布局；临时修改的提示词在结束时恢复，不触发模型或群消息。没有 Context 包时此用例跳过。

API 表单用例对聊天 Provider、嵌入、网页工具和 Memory 的实际配置执行编辑与保存，核对完整值未丢失、开关及枚举/Option 切换保留原值。用例不打印凭据、不重载连接配置、不调用外部模型；所有写入均在结束时恢复。

`tests/layout.spec.ts` 验证两处分隔线的拖动、键盘操作、刷新后宽度保留和双击复位，以及数组项增删后保存保持完整值、1280×720 桌面无整页溢出。截图位于已忽略的 test-results。

运行日志的 HTTP 验证包含未登录拒绝、初始回放、实时增量、Last-Event-ID 续接、旧宿主游标重置以及关闭时结束 SSE。`tests/logs.spec.ts` 使用模拟日志验证本地筛选、对象过滤、暂停跟随、回到最新和桌面视口，不写配置或发送群消息。
