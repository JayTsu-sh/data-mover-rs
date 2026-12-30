# Filter DSL (filter.rs, 4849 行)

## 这是什么

`filter.rs` 是项目最大的单文件 (4849 行)，**不是简单的黑白名单**，是一个**剪枝决策树**：

> 给定当前条目和当前位置，回答"跳过 / 继续扫这层 / 子项还要不要过滤"。

## 三元组语义 (核心，不能错)

`should_skip()` 返回 `(should_skip, continue_scan, check_children)` 三元组：

| 元 | 含义 | 影响 |
|---|---|---|
| `should_skip: bool` | 当前条目是否跳过 | 单条目级别 |
| `continue_scan: bool` | 该目录是否继续往下扫 | 子目录递归 (仅对目录有意义) |
| `check_children: bool` | 子项是否还需要过滤 | 子目录递归 |

**三个分量独立**，不能互相推导。

例：
- `(true, true, true)` — 跳过当前但继续扫，子项也要过滤。
- `(true, false, false)` — 跳过当前且停止整个分支 (剪枝)。
- `(false, true, false)` — 收当前条目，子项不再过滤 (例如 "目录匹配后子项全收")。
- `(false, false, false)` — 收当前条目，停止扫描，子项不过滤。

**改 `should_skip` 前必须想清三个语义独立性**，并在 PR 描述中说明每种组合的预期行为。

> `continue_scan` 是"要不要把这个目录排进待扫队列"，不是"要不要继续扫同级兄弟"。
> 四个 legacy backend 的用法都是 `if is_dir && continue_scan { subdirs.push(..) }`；
> 默认返回值 `(false, is_dir, true)` 对文件给 `false`，若解释成"同级"则每个文件都会终止本层扫描。

### role-based traversal 的映射

`crate::DslTraversalFilter` (`src/filter_traversal.rs`) 把三元组映射到
`traversal::TraversalDecision`：

| 三元组 | `TraversalDecision` |
|---|---|
| `should_skip` | `emit = !should_skip` |
| `continue_scan` | `descend` |
| `check_children` | `filter_children` |

`filter_children = false` 是**传递性**的：整棵子树都不再调 `should_skip`，连 exclude 也绕过
(legacy `dir_tree.rs` 的 `need_filter` 同语义)。

只有**没有 exclude，且白名单仅由正向 `path == ...` 条件经 AND / OR 组合**时，
命中的目录才允许子树免检。正向路径命中可通过祖先匹配传递给后代；`path != ...`
不具备这个保证，例如 `path != "k/**/blocked"` 保留 `k/a`，但必须排除 `k/a/blocked`。
祖先匹配允许每个 `**` 匹配零段，例如 `path == "k/**/a"` 命中 `k/a` 后，
`k/a/allowed` 仍继承路径命中；存在 exclude 时也不会因逐项评估而误排除它。
存在 exclude 或白名单含 name / modified / accessed / dir_date 等条件时，被保留目录的子项仍逐项评估。
`dir_date` 按当前目录自身的日期判断。文件和无日期目录不提供日期。白名单在祖先通过时透传，黑名单的日期条件不命中，其他条件仍独立求值。
`dir_date` 的日期常量支持 YYMMDD（20YY）、YYYYMMDD 和 YYYY-MM-DD，月日允许省略前导零。
三种形式都校验实际日历日期。已有的带时分秒常量如 `'1969-12-31T12:00:00'` 按 UTC 解释，
`==`、`!=` 按 UTC 日比较，纪元前的中午仍属于当天。目录名优先取有效的 YYYY-MM-DD，再按顺序查找 YYYYMMDD 或 YYMMDD。忽略不存在的日期并继续寻找后续候选，祖先也按同一规则提取。

白名单 OR 只有在两边都能排除后代且至少一边要求剪枝时才停止下钻。例如 `path == k or accessed < 7d`
遇到 30 天前访问的目录 x，跳过 x 但继续检查子项，仍能选中今天访问的 x/recent。
`path == k or path == j/p` 和 `path == k or path == 'j/**'` 均可排除 x 的后代，仍直接剪枝。
`path == k or path == '**/recent'` 可能在更深处命中，仍要下钻。单独的路径条件保留已有的下钻规则。

白名单的每个 `dir_date` 都检查祖先目录。父目录观测失败时遍历仍会报告失败并列举子项，
即使父目录未能求值，子项也必须遵守祖先日期约束。OR 内各条件独立检查，例如
`dir_date <= 20240301 or accessed < 7d` 遇到 30 天前访问的 `20240501` 时，跳过该目录但继续过滤子项。
目录内 30 天前访问的文件不入选，近期访问的文件仍由时间分支选中。进入更深的 `20240501/20240101`
也不能重新激活已被排除的日期分支。判断使用相对遍历根的 `file_path`，忽略文件名里的日期。
直接调用 `should_skip` 时需提供相对路径才能检查祖先，缺少路径时只能判断当前条目。

在 `path == k or (accessed < 7d and path == j)` 中，旧目录 x 的时间未命中仍要核对路径，
从而排除整棵 x 子树。旧目录 j 则跳过自身、继续下钻并逐项过滤。对调 AND 条件也得到相同结果。
白名单 AND 在目录上只有确定整棵子树都不可能命中时才因不匹配短路。例如
`(path == k or accessed < 7d) and dir_date <= 20240301` 遇到旧目录 `20240501` 时，
左侧只要求隐藏目录，仍须检查右侧日期并剪枝。交换两边也不会选中其中的近期文件。

黑名单 OR 在目录上只有确定剪枝时才因命中短路。例如
`accessed < 7d or (path == 'logs/**' and modified < 30d)` 遇到近期访问的 `logs/2024` 时，
若目录近期修改则剪枝，若目录缺少 mtime 则只隐藏目录并继续过滤子项。黑名单仅隐藏目录时，
白名单仍能禁止下钻。文件保留原有短路行为。

解析时为每个 AND、OR 记录子树是否含有 `path` 或 `dir_date`。目录的跳过决定已确定时，
无需再求值不能改变下钻决定的分支。例子是 `type == file and (name == '*.csv' or name == '*.txt')`，
遇到目录时只检查类型。该标记不参与续扫指纹，也不改变时间字段依赖。

黑名单中的 `path != 'k/**/keep'` 在 `k/a` 只隐藏当前目录，后代仍可能匹配 `keep`。
例如与 `accessed < 7d` 做 OR 时，即使 `k/a` 最近访问过，也应选中 60 天前访问的
`k/a/keep`，排除同龄的 `k/a/drop`。已确定前缀不符的目录仍可整树剪枝。

| 目录求值结果 | 跳过当前条目 | 继续下钻 | 过滤子项 |
|---|---|---|---|
| 仅拒绝当前目录 | 是 | 是 | 是 |
| 白名单排除整棵子树或黑名单命中整棵子树 | 是 | 否 | 否 |
| 保留目录且需逐项检查 | 否 | 是 | 是 |
| 无黑名单且只有正向路径条件命中 | 否 | 是 | 否 |

列举可能更新目录 atime，固定时钟也无法恢复原值。黑名单若能依靠目录 atime 剪枝，
例如 `path == b and accessed < 7d`，普通扫描保留原语义。开启检查点或传入旧检查点时，
两种调度顺序都会在列举前返回 `ResumeRefusal::FilterNotResumable`。包装器必须传递空的
`resume_key()`，要求检查点的调用方应在重置任务前检查。独立 OR 分支、只匹配文件的
类型条件和白名单仍支持续扫。判断保守处理路径和时间范围，不求解任意条件间的互斥关系。

DSL 续扫指纹绑定有序表达式和求值语义，按下列顺序选择版本。

- v11 用于排除式含 `dir_date` 的规则。父目录观察失败时，后代仍按同一个祖先的路径、名称和类型验证整条排除式，不能借用后代的时间或大小。
- v10 用于仅包含式含 `dir_date` 的规则，拒绝旧版误排文件或错误解释非法日期产生的进度。
- v7 用于黑名单中带有 `**` 且其后还有路径段的 `path !=`，拒绝旧版误剪枝产生的进度。
- v6 覆盖可能被旧短路规则跳过的 `path` 条件。包括白名单 OR 之外的 AND
  右子树、黑名单 OR 右子树，以及同时有黑名单时的整棵白名单。只看语法位置，不推断某次遍历是否实际短路。
- 其余含 OR 的白名单使用 v5。
- 其他非空过滤沿用 v4，无过滤任务保留 v2。指纹不符时返回 `ResumeRefusal::Mismatch`，
  调用方须从头扫描。检查点格式不变。

被 filter 拦下的目录在遍历输出里是**可观测**的，`(emit, descend)` 两个分量各自对应不同的证据：

| `(emit, descend)` | 遍历输出 |
|---|---|
| `(false, true)` 隐藏但下钻 | 没有自己的 `Entry`，但有自己的 `DirectoryListed`；父目录块的 `counts.filtered` 加一 |
| `(true, false)` 发出但不下钻 | 有 `Entry`，没有 `DirectoryListed`；只进父目录块的 `counts.pruned_dirs`，**不算** `filtered` |
| `(false, false)` 两者皆无 | 既无 `Entry` 也无 `DirectoryListed`；父目录块同时计 `filtered` 和 `pruned_dirs` |

所以 `filtered` 只意味着"有子项没被输出"，与"有子树没被下钻"是两件事，别把它们合起来读
(P7 C2 起计数见 `src/traversal/counts.rs`，`listed == emitted + filtered + failed_children + vanished`)。
下游判断"能不能安全删除目的端多余条目"按 `ScanFailure` 文档上的删除安全规则 (P7 §4.1)：有 filter
或 `max_depth` 时，旧代条目用同一个 filter / 深度判定，被排除或截断的不参与删除。

`FilterInput` 各字段的取值口径：

| 字段 | 取值 |
|---|---|
| `file_path` | **相对遍历根**，`/` 分隔、无前导 `/`；Local 的 `./` 前缀会被剥掉。不是条目最终发布的 backend 相对路径 |
| `file_name` | 最后一段 |
| `file_type` | `file` / `dir` / `symlink` / `special` |
| `extension` | 与 `Path::extension` 一致：最后一个 `.` 之后，且该 `.` 前必须有内容，所以 `.bashrc` 没有扩展名。永不为 `None` |
| `size` | 目录取 `Some(0)`，否则 `size` 条件会退化成放行的 `LazyMatch`。S3 版本化桶上一个 key 一项（P7 C11b）：`size` = 当前版本的大小，`modified` = 最新一条记录的时间；当前已删的 key（最新是删除标记）`size` 取 `None`、`modified` 是删除标记的时间（会命中“最近修改”类条件），**有意保留**这个 `LazyMatch`（用户决定 2026-09-25）：`size` 条件本身从不滤掉标记（表达式里的其他条件照常判断），这样历史迁移会带上大文件的删除记录 —— 标记不带数据；目的端该 key 上没有对象时，重放一个从没拷过的 key 的删除不改任何数据（有对象时重放会把它藏到新标记后面，是否重放由调用方判断） |
| `modified` / `accessed` | 条目修改／访问时间（epoch 秒）。取不到时白名单按 `LazyMatch` 放行，黑名单里该叶子直接判不命中（缺值不能证明排除，见下）。S3 对象没有访问时间：后端在 `MetadataCapabilities` 里把 `TimestampField::Accessed` 声明为 `NotApplicable`，data-mover 由 `TraversalFilter::required_timestamp_fields()` 汇总字段、`configuration::validate` 在遍历启动时拒绝带 `accessed` 条件的任务。包装器须转发字段依赖，产品层还须在重置扫描、创建代次或写入前调用同一 `validate_timestamp_fields` 规则。NFS 没有出生时间：`TimestampField::Created` 声明为 `NotApplicable`，ctime 只作为变更证据保存在 `TimestampMetadata::changed`，不会被当作创建时间 |

**待观察的时间不能先评估**：`FilterExpression::referenced_fields()` 的 `modified` 或
`accessed` 为真时，适配器通过 `TraversalFilter::required_metadata()` 声明 `Timestamps` 依赖。
调用方必须在 `ObservationPlan` 中显式选择 timestamps 模式；`Omit` 在列举前报配置错误，
过滤器不会自动扩大观察计划。`InlineOnly` 仅复用列举信息；`BestEffort` / `Required`
在信息不足时允许额外观察。依赖已由 inline 信息确定的条目立即决策，被过滤的条目不做仅为输出准备的观察；
依赖需要 I/O 时，完成一次选定计划的观察后再决策。候选的 `metadata`、`modified` 与 `accessed`
来自同一份观察结果，两条路径一致。
非空的时间字段依赖同时绑定到遍历检查点。仅保存族级依赖的旧时间过滤检查点会触发
`ResumeRefusal::Mismatch`，需要重扫。没有时间字段依赖时不增加字段掩码，仍按上述表达式规则选择指纹版本。

**最终缺失值保持放行方向**：`Required` 要求元数据族可用，不保证其中每个字段存在。
`InlineOnly` 缺少列举时间、或已完成的 timestamps 没有 `modified` / `accessed` 时，过滤器收到最终 `None`：
白名单里时间条件返回 `LazyMatch`，组合规则 (`Match & Lazy = Match`、`MisMatch | Lazy = MisMatch`) 不变；
黑名单里缺值的时间叶子直接判不命中，不会被 AND 吸收成命中（缺值不能证明排除，否则一个缺失时间
就能让整棵子树被误剪）。调度层不会把尚待补取的时间当作最终缺失值提前评估。

## 逻辑等价比较

`FilterExpression` 保留 AST 用于实际过滤，通过临时 ROBDD 比较布尔组合是否等价：

- `logically_equivalent(&self, other: &Self) -> crate::Result<bool>`：复用已解析的表达式。
- `logically_equivalent_str(&self, other: &str) -> crate::Result<bool>`：先调用现有解析器，再比较。

比较满足交换律、结合律、分配律、幂等律和两种吸收律，例如
`A or (A and B)` 与 `A` 相等，`A and (A or B)` 与 `A` 相等。
每个完整条件以解析后的字段、操作符和值作为独立布尔变量；路径预计算缓存不参与身份判断。
不推导不同条件间的大小关系、glob 等价性或 `==` / `!=` 的互补关系。
相对修改时间保持相对天数，采用精确值比较，正负零视为相同。

每次比较共用一个条件表和 ROBDD 上下文，最多包含 256 个不同条件、65,536 个决策节点，
以及 1,000,000 次构建/运算步骤。超过任一上限返回 `StorageError::OperationError`，
不把超限当作不相等。字符串接口保留现有解析器的错误。

此处的布尔等价不保证实际遍历决策一致：AST 求值的短路顺序、`LazyMatch`、
`PartialMatch` 和路径附加信息仍可能影响目录裁剪。因此比较结果不得用来替换执行 AST，
也不得用于认定断点恢复兼容；续扫仍以带语义版本的原始 AST 指纹为准。

## 表达式形式

```
name matches "*.rs" AND size > 1M
modified > 7d
NOT (path contains "node_modules") AND extension = "ts"
modified > "2024-01-01" AND modified < "2024-06-30"
```

支持的操作：`AND` / `OR` / `NOT` / `()` / `>` / `<` / `=` / `!=` / `matches` / `contains`。

## Lexer

- 在文件前 ~400 行。
- Token 类型：`Identifier`, `String`, `Number`, `Operator`, `LParen`, `RParen`, `Keyword`。
- 错误：`StorageError::InvalidToken` / `MismatchedParentheses` / `InvalidFilterExpression`。

新增 token 必须：
1. 加 lexer 分支。
2. 加 parser 分支。
3. 加单测在 `mod tests` (filter.rs 内)。

## glob 匹配

```rust
const GLOB_MATCH_OPTIONS: glob::MatchOptions = glob::MatchOptions {
    case_sensitive: true,
    require_literal_separator: true,
    require_literal_leading_dot: false,
};
```

`require_literal_separator = true` 意味着 `*.rs` 不会匹配 `sub/foo.rs`。这是有意的 — 允许用 `**` 显式跨层。

**所有 glob 调用必须用 `GLOB_MATCH_OPTIONS` 常量**，禁止散写 `MatchOptions { ... }`。

## 时间条件

`modified` 与 `accessed` 共用同一套值解析与求值语义：

```rust
enum TimeValue {
    RelativeDays(f64),     // 例: 7d, 30, 0.5
    AbsoluteEpoch(i64),    // Unix 秒
}
```

- `RelativeDays(7.0)` 仅表示七天的间隔。`accessed > 7d` 选上次访问距今超过七天的条目，`modified < 7d` 选最近七天内修改的条目。
- `AbsoluteEpoch(1704067200)` = "2024-01-01 UTC 之后修改／访问的"。

值的形式按下面的顺序判定：

1. 带引号且含 `-` 或 `T` → ISO 8601（`"2024-01-01"`、`"2024-01-01T08:30:00"`）。
   日期／时间必须是固定宽度（`dddd-dd-dd`、`dd:dd:dd`），`2024-1-1` 报错；秒只接受 `00..59`。
2. 全为 ASCII 数字、且去掉前导零后仍有 8 位 → 紧凑日期 `YYYYMMDD`，宽度必须正好 8 位。
   `20250115` 是日期，`00000101` 仍按相对天数（101 天）处理。
3. 其余按相对天数，只接受数字和小数点（可带 `d` 后缀）：`7d`、`30`、`0.5`。
   `12h`、`3days`、`-7d`、`1e3` 一律报错。

`==` / `!=` 只对绝对日期有意义（按 UTC 日比较）；相对天数配 `==` / `!=` 直接报错。
对外暴露的字段定义（`get_filter_field_definitions`）为两种时间字段列出六个操作符。编辑器对相对天数只提供
`>` / `<` / `>=` / `<=`。缺值策略、后端能力声明与 data-mover 的字段级校验见
[`accessed` 时间条件](../../docs/design/filter-accessed-time.md)。

解析后，相对条件保留为 `RelativeDays`；`should_skip` 及未设时间基准的
`DslTraversalFilter` 在每次求值时使用当前时间。调用方可用 `should_skip` 的 `now_epoch` 参数或
`DslTraversalFilter::with_time_anchor(unix_seconds)` 固定本轮评估时间，
包含、排除与全部子表达式共用该值，重试同一轮时复用。绝对日期
解析为固定的 `AbsoluteEpoch`。因此，未固定基准时，同一表达式与同一份条目元数据在不同时间
求值，相对条件的结果仍可能变化。

`DslTraversalFilter::selection_key()` 返回不含时间基准的有序解析树指纹，可由调用方
持久化用于比较过滤选择。它不合并交换过顺序的布尔表达式，也不能单独证明任务绑定、
元数据计划或 checkpoint 兼容。固定时钟模式的 `TraversalFilter::resume_key()`
另包含时间基准，换窗口会明确拒绝旧 checkpoint；默认实时模式保持原有行为。
真实 Local 测试分别覆盖 unordered／blocks 的窗口命中及换窗口后的拒绝，迁移任务
是否重新枚举和是否清理目标仍由调用方决定。

`FilterExpression::has_relative_time_condition()` 遍历已解析的 AST：任一分支含
`TimeValue::RelativeDays` 即返回 `true`，包括当前条目求值时可能短路的分支。
绝对日期时间条件和 `dir_date` 返回 `false`。这是保守的结构判定，
不保证具体条目的匹配结果一定变化；解析错误由 `parse_filter_expression` 返回。

## 目录名匹配

`dir_matches_date_filter` 支持递归匹配目录命名模式：

- `2024-01-*` 匹配 `2024-01-01`, `2024-01-15` 等子目录。
- 用于按日期分桶的归档目录加速 (不进不可能匹配的目录)。

修改这个函数前先看现有 4-5 种命名模式的处理。

## 与遍历的关系

`DslTraversalFilter` 把 DSL 三元组适配为 `TraversalDecision`；backend 只描述条目。
列举可回答的判断按页执行；需要 modified 的条件等时间戳观察完成后再决定。
过滤隐藏条目仍计入 totals；是否下钻、是否继续对子项过滤由同一 decision 决定。

## S3 目录对象（P7 F5）

S3 的键 `p/d/`（目录 `p/d` 自己的对象，有没有内容都算）是 `p/d` 块里的一个 **File** 条目：filter 看到
`type == "file"`、`name` = 目录名 `d`（最后一个非空段，不是空串）、`path` = `p/d/`（带尾 `/`，相对扫描根）、
`size` / `modified` 来自列举，扩展名按 `d` 算（`x.tar/` 的扩展名是 `tar`）。所以：

- `type == "file"` 会匹配到文件夹标记；`size > 0` 把有内容的目录对象与纯标记分开；`type == "dir"` 不匹配它。
- `name == "d"` 同时命中目录 `p/d` 与它的对象 `p/d/`；`path` 的 glob（如 `p/d/*`）可能也命中 `p/d/` 本身
  （`*` 可以匹配空串）—— 写路径条件时注意。
- filter 剪掉 `p/d`（不下钻）时 `p/d/` 跟着不列；`p/d` 被隐藏但仍下钻时，`p/d/` 按它自己的条件判定。
- 三元组本身没变（规则 F1 不触发）。

## 传输 artifact 不进三元组

所有列举（legacy 与 role-based，全部后端）在调用 `should_skip` **之前**就丢掉相对根任一段以 `.data-mover-`
开头的条目 (ADR-0006 C3b)。放在后面的话，「跳过但继续下探」分支会走进 `.data-mover-stage/` 把里面名字普通的
子项报出来。三元组语义本身不变。

## 已知陷阱

| 陷阱 | 应对 |
|---|---|
| 散写 glob 选项 | 必须用 `GLOB_MATCH_OPTIONS` |
| 三元组某一元改了忘了对应另两元 | PR 描述必须列三元组组合表 |
| 时间字符串 timezone 默认 | 默认 UTC，文档化 |
| `dir_matches_date_filter` 递归边界 | 加单测覆盖 `2024-*` vs `2024-01-*` 区别 |
| 大表达式 stack overflow | parser 限制嵌套深度 |

## 改 filter.rs 时

1. 调 `filter-expert` agent (本项目专设)。
2. 输出契约：`EXPRESSION-PATH / TUPLE-IMPACT / EDGE-CASE / TEST-NEEDED`。
3. 必须在 PR 描述列三元组组合表。
4. 必须加单测覆盖修改的语义。
5. 跑 `make e2e-local` + `cargo test filter::`。

## 拆分候选

filter.rs 4849 行可拆为：
- `filter/lexer.rs` — token 化 (~400 行)。
- `filter/parser.rs` — AST 构造。
- `filter/eval.rs` — `should_skip` 三元组实现。
- `filter/glob.rs` — `GLOB_MATCH_OPTIONS` + `dir_matches_date_filter`。
- `filter/time.rs` — `TimeValue` + 时间表达式。

拆分前调 `architect` agent 出 PLAN，确保不破坏对外 API。
