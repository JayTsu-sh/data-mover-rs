# Filter DSL

## 这是什么

`crates/traversal/src/filter.rs` 及其子模块负责条目选择与目录剪枝。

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
存在 exclude 或白名单含 name / modified / dir_date 等条件时，被保留目录的子项仍逐项评估。

### 目录剪枝与排除

[PR #223 评审记录](../../docs/reviews/2026-12-31-pr-223.md)列出原始反例和断点复现步骤，见[本轮修复与验证](../../docs/reviews/2026-12-31-pr-223-closure.md)。

命中黑名单可以隐藏当前目录。要停止下钻，还需排除所有后代。正向路径命中能向后代传递，
与名称、类型、时间等逐项条件组合的 AND 需要继续检查子项。
对于 `path != "keep/**/c"`，`drop` 与固定前缀不同，可以剪枝。
`keep/b` 只是当前层未匹配后缀，必须继续访问 `keep/b/c`。

黑名单 OR 中，若左支仅隐藏目录，仍需检查右支能否排除整棵子树。任一支能证明
整树排除就停止下钻。白名单 OR 必须两支都排除整树才能剪枝。固定前缀不相交可作为
排除整树的依据，`**` 后的后缀在当前层未命中时仍须保留后代命中的机会。
白名单 OR 内的 AND 即使先遇到不匹配的名称，仍要保留另一支能排除整树的路径或日期条件。
例如 `(name == pick and path == keep) or path == logs` 在 `drop` 可剪枝，交换 AND 的左右支也一样。
OR 左右两支只有一支能拒绝整树时，当前目录未命中不能替代外层 AND 的判断。
例如 `(name == extra or path == keep or path == logs) and path != drop` 必须在 drop 剪枝，
交换 AND 两侧仍然剪枝。改成 `path != '**/private'` 后应继续访问 drop/y/extra。
反过来，若 OR 两支都能排除整树，前面的条件仅拒绝当前目录也不能跳过这个 OR。
例如 `type == file and (path == keep or path == logs)` 在 `drop` 剪枝，
交换 AND 两侧或把类型条件换成 `path != 'drop/**/f'` 仍剪枝。
没有 OR 的独立 AND 沿用原有顺序短路行为。
若黑名单仅隐藏当前目录，仍按完整白名单的下钻决定执行。解析时记录白名单能否证明整树排除。
只有路径和目录日期能给出这种证据，AND 需要至少一支具备这种能力，OR 需要两支都具备。
正向路径以 `**` 起始时，任意目录下都可能出现命中的后代，所以仅凭它不能拒绝整棵子树。
例如 `path == '**/keep' or path == logs` 无需复核已隐藏的目录，换成 AND 则仍需检查 logs。
这个结论不适用于否定条件或带固定前缀的 `keep/**/f`。
根路径、仅由 `**` 组成的路径和 `**/*` 覆盖全部键，在黑名单中单独使用时始终剪枝，
取反时始终不排除。`**/keep` 只在路径或祖先实际命中时才排除整树。
不可能剪枝时直接保留隐藏决定，避免对每个目录重复执行长名称列表。后代仍可能被选中时，
继续下钻并逐项过滤。已能剪枝时，添加仅隐藏该目录的黑名单不会增加列举请求或失败。
S3 为判断前缀类型可能先探测一层，剪枝后不会继续列举更深层的前缀。

`path` 只支持 `==` 和 `!=`。解析时遇到 `<`、`<=`、`>` 或 `>=` 返回 `InvalidFilterExpression`，
全扫和读取进度前均会拒绝。旧表达式须改为支持的 glob 比较并重新扫描。

glob 在字符类外按平台分段。`[!/]*/*.rs` 有两段，`a/main.rs` 应能经 `a` 被找到。
Windows 上 glob 同时识别 `/` 和 `\`，其他平台只识别 `/`。对象键本身保持原样，只有 `/` 构成真实的祖先边界。
例如在 Windows 上，`path == 'a/b/c' or path == 'x/y'` 必须进入名为 `a\b` 的目录才能交付 `a\b/c`。
`path == 'a/b'` 对 `a/b\c/file` 没有祖先命中，不能从目录名中间截取前缀。
路径分段随表达式编译。检查日期祖先时，否定路径只推进到正在判定的祖先或第一个 `**`，
不从后缀未匹配推断整树不相交。完整模式按原始对象键匹配，包括连续分隔符。
多段模式中的空段占一个位置。祖先匹配使用原始键的前缀，不能将 `a//b` 当成 `a/b`。
末尾的斜杠仍表示同一目录。普通判断和日期祖先复核使用同一个原始键边界。
没有 `**` 的单段模式从首个具名目录继承。若原始键含前导斜杠，该目录自身仍按完整键比较，
只有更深的条目才会继承其名称匹配。不能提前剪掉仍可能匹配的后代，也不能从空段本身推导否定命中。
例如黑名单 `path == '*' and dir_date == 20240101` 在 `/keep/20240101` 剪枝，
即使跳过该项，也排除 `/keep/20240101/20240501`。在 `/20240101` 自身没有可继承的具名父段，
因而不会排除 `/20240101/20240501`。这些带前导斜杠的例子仅适用于直接调用 `should_skip`。
`TraversalCandidate.path` 为不带前导斜杠的相对路径，遍历进度不记录此类原始输入。
去掉尾斜杠后没有路径段的模式（如 `path == '/'`）表示根，在普通匹配和日期祖先复核中均包含所有条目。
黑名单和白名单只有在使用同一段原始路径时才能复用祖先匹配结果。交换路径和日期的顺序不会改变根的继承。

空段本身不能证明某个有名称的祖先满足否定路径。固定前缀内遇到空段与模式不符时，
保留该差异，推进到下一个有名称的固定段后再确认。若接下来是 `**` 且已有具名后代，
只有 `**` 之前的差异可作为依据。固定长度模式若恰在空段结束，不能凭这个空段排除后代。
例如黑名单 `path != 'a/x/*' and dir_date == 20240101` 在 `a//20240101` 上排除整树，
即使观察失败跳过该项，直接检查 `a//20240101/20240501` 也排除整树。
换成 `path != '*/x'` 则第二段为空且没有后续固定段，不能凭它停止下钻。
Windows 上，目录名末尾的一个或多个反斜杠也可产生空段。
黑名单 `path != '*/x/**/f' and dir_date == 20240101` 在 `20240101\\` 上仅隐藏目录，
跳过父项后仍交付 `20240101\\/20240501`。若子项也叫 `20240101`，到这一层才有具名后代确认差异，因而剪枝。

检查 `a//b/c` 时，
`path == 'a/*/*/c' or path == 'x/y/z'` 在 `a//b` 上返回 `(true,true,true)`，
附加 `name == b` 黑名单后也一样。以上约定用于能够提供原始对象键的过滤调用方，
不改变各后端支持的目录层级。

每个白名单 `dir_date` 条件独立检查相对路径上的祖先日期。父目录被黑名单隐藏、
被其他分支保留或因观察失败没有执行过滤，均不会使子项绕过该条件。续扫使用同一规则。
`dir_date <= 20240301 or name == pick` 在 `20240501` 下保留 `pick`，跳过 `plain`。
若日期条件在最外层 AND，`pick` 也应被排除。

若父目录观察失败，失败事件仍会交付。黑名单可从相对路径重建整树排除，但 AND 各条件必须在
**同一个祖先**上都能排除整树。路径可以继承更早的匹配，日期不可跨目录拼接成区间命中。
名称、扩展名、类型、大小和修改时间只能决定当前项。例如 `name == '20240101' or dir_date <= 20240301`
会排除 `20240101/20240501`，将 OR 改成 AND 则只隐藏父目录。无日期目录及文件上日期叶子
原有的当前项匹配行为保持不变。解析时为每个 AND、OR 分支记录后续求值所需的日期信息。
没有 `dir_date` 时跳过日期祖先检查。有 `dir_date` 时，解析器另外保留能证明祖先整树排除的部分。
只有路径和目录日期可以提供证据。AND 需要两侧都能提供证据，OR 保留能提供证据的分支。
独立的纯路径 OR 分支交给普通路径判断，避免为每层日期重复检查。若只剩路径，就跳过日期祖先复核。
路径分支与日期做 AND 时仍要保留，例如 `(path == a or path == b) and dir_date == 20240101`。
解析时逐个合并操作数，避免对长 OR 链再次递归生成祖先条件。当前项仍按原表达式判断。
长链的选版、普通求值和祖先复核共用有序遍历。左侧只隐藏目录时，若 OR 右侧没有路径或目录日期，
可保留隐藏结果。若右侧可能排除整树，仍须继续检查。指纹保持原来的左右顺序、括号和叶子拼写。
是否全为正向路径在解析时确定，命中目录后无需再次遍历白名单来决定后代是否免检。
单次遍历中，当根节点的两个子节点都是叶子，或左子节点为叶子且能直接短路时，遍历栈无需堆分配。
平铺 AND、OR 按左结合解析。即使首项命中，求值也可能需要先保存右侧分支，临时栈空间随树高增长。
最后一个所有者逐个释放共享分支。
有日期条件时，区间判断只需最早和最晚日期，白名单中的 `!=` 还需检查区间内部的日期。
分支信息不参与指纹。实际祖先日期和路径匹配结果只在一次候选求值内缓存，不跨目录或线程共享。

目录名只提取有效公历日期。例子中 `20240231` 是无日期目录，`20240229` 有效。
无效候选之后仍会尝试其他候选。先找有效的 YYYY-MM-DD，再逐串检查连续数字。
每串至少八位时只尝试前八位 YYYYMMDD，年须至少 1900。恰好六位时尝试 YYMMDD。
例如 `20240231_20240229` 可提取后者，`2024023120240229` 不含第二个独立数字串。
`dir_date` 和绝对时间 `modified` 的
`==`、`!=` 按 UTC 自然日比较，负秒数也向下取整。例如纪元前一纳秒属于 1969-12-31，
不属于 1970-01-01。其余大小比较仍按 Unix 秒执行。表达式中的绝对日期值（`dir_date` 和 `modified` 共用的解析器）
遇到非法日期、越界时分秒或非 8 位的紧凑长日期会返回 `InvalidFilterExpression`。
`dir_date` 另支持 6 位 YYMMDD，年份按 2000 + YY 解释。
`modified` 对八位及以上纯数字按字面长度判断，含前导零和引号内数字。仅合法的八位
YYYYMMDD 可用。九位或更长的纯数字即使超出整数范围也会报错。短数字、`7d` 和
`0.5` 等仍为相对天数。升级时若原先用八位纯数字比较相对天数，需先核对运算符。
带显式加号的长整数（包括引号内的值）也须核对。旧版按数值阈值进入日期解析，可能误读前八个字符。
对所有六种比较，非负整数的数字部分达到八位就校验完整日期字面量。此时不允许加号。
`modified > +20240101`、`modified == +20240101` 和 `modified != '+20211011'` 均在解析时返回 InvalidFilterExpression。
`modified > +30` 仍表示相对 30 天。
表示日期请去掉加号并核对日期，例如 `modified != 20211011`。
仅对 `<`、`<=`、`>`、`>=` 用 `20240101d` 表示天数。
`==` 拒绝相对天数，`!=` 配相对天数虽能解析，对有修改时间的条目恒为假，不可据此迁移。两版能解析同一配置时仍须核对结果和断点。

下表按 `(should_skip, continue_scan, check_children)` 描述目录决策。示例均假定目录缺少 mtime。

| 白名单 | 黑名单 | 目录 | 三元组 |
|---|---|---|---|
| 无 | `path == keep and modified < 7d` | `keep` | `(false,true,true)` |
| 无 | `(modified > 7d and type == dir) or path != "keep/**/c"` | `keep/b` | `(true,true,true)` |
| 无 | `(modified > 7d and type == dir) or path != "keep/**/c"` | `drop` | `(true,false,false)` |
| 无 | `(modified > 7d and type == dir) or (path == keep and type == dir)` | `keep` | `(true,true,true)` |
| `path == other or name == a` | `modified > 7d and type == dir` | `keep` | `(true,true,true)` |
| `path == keep` | 无 | `keep` | `(false,true,false)` |
| `(path == other or name == pick) and dir_date <= 20240301` | 无 | `20240501` | `(true,false,false)` |
| `dir_date <= 20240301` | `path == 20240501 and type == dir` | `20240501` | `(true,false,false)` |
| 无 | `(path == 'keep/*' and type == dir) or path == 'keep/old'` | `keep/old` | `(true,false,false)` |
| `path == keep or path == 'logs/**/archive'` | 无 | `drop` | `(true,false,false)` |
| `(name == pick and path == keep) or path == logs` | `path == drop and type == dir` | `drop` | `(true,false,false)` |
| `path == keep or name == pick` | `path == drop and type == dir` | `drop` | `(true,true,true)` |
| `path == '/'` | `path == '/' and dir_date == 20240101 and name == never` | `20240501/sub` | (false,true,true) |
| 无 | `path != 'a/x/*' and dir_date == 20240101` | `a//20240101/20240501` | (true,false,false) |
| 无 | `path != '*/x' and dir_date == 20240101` | `a//20240101` | (true,true,true) |

### 续扫兼容性

有序表达式和语义版本共同决定 DSL 续扫指纹。按下列优先级选择版本，包括嵌套和可能短路的分支。

**v14** 优先于以下版本。白名单最外层的 AND 链含有 OR，且链中有可能被短路的整树拒绝条件，
或可凭固定前缀不相交而剪枝的路径时，整条链都要保留子树证据。
可能被跳过的条件也包括整个右侧 OR，此时它的每一支都必须有能力拒绝整树。
只有左侧能在同一类目录上仅拒绝当前项，才可能跳过右侧的整树判断。具名目录与无名根分开检查。
例如 `type == dir and (path == keep or path == logs)` 在目录上总会计算右侧，仍选 v5。
`path != drop and path == keep and (type == file or name == extra)` 保留 v2。
第二项改成 `path != '/'` 后，无名根处原本会跳过该判断，需 v14。
最终缺失的修改时间单独产生 LazyMatch，不会让 AND 短路。若它与路径拒绝做 OR，结果可能只拒绝当前目录。
因此 `(modified < 1e30 or path == keep) and path != drop` 仍需 v14，即使所有已知时间都能满足比较。
在仅把 `/` 视为分隔符的平台，`path == '**/?*' and (path == keep or path == logs)` 的左侧
覆盖全部具名目录，仍选 v5，指纹是否保留另按下文的分隔符规则判断。
旧断点可能保存多余的列举、失败和不同的剪枝计数。
只在黑名单内或包在外层 OR 内的组合不触发 v14，后者本来就会复核各支。
含目录日期的右侧本来就会执行，仍需检查它里面可能短路的 AND。
版本根据规则结构保守判断，不推断不同谓词之间的等价或矛盾关系。

例如 `(name == extra or path == keep) and path != drop` 从 v5 升到 v14。
把末项换成 `path == 'logs/**/a'`，即使交换 AND 两侧也需要 v14。
换成 `type == file`、`path == '**/extra'`、`path != '[z-a]'`、
`path != '.data-mover-*'` 或 `(path != drop or dir_date == 20240101)` 仍为 v5。
列举时按下述名称约束同时决定求值和选版，直接调用 should_skip 仍可提供原始名称。

1. **v13** 适用于 Windows 上满足下述 v8 多段结构的任一侧路径。即使同时命中 v9 也按 v13 处理。
   固定前缀的 glob 深度可能与对象目录层数不同。空段差异须跨祖先保留，连续分隔符不能确认差异。
   直接判断、失败父项的重建以及不含日期的规则都可能受影响。此类进度不复用本地中间版 v10 至 v12 的断点。
   单段 `keep` 和 `**/keep` 等仍按后续规则处理。
2. **v9** 用于黑名单中可能改变祖先或固定路径判断的表达式。当黑名单含 `dir_date`，并含以下任一种路径时，须避免复用旧的祖先判断。第一种为正向的根或单段路径（不含 `**`），第二种为首个 `**` 前存在固定段的否定路径。另有不含 `**` 的多段否定路径，即使没有日期条件，也可能改变空段边界的直接剪枝。只在对应分支可能影响目录时触发，白名单单独使用相同路径不触发 v9。
   - 目录不可能命中的分支不升级，例如 `type == file and path != 'keep/5'` 保留 v8，
     `type == file and path == keep and dir_date == 20240101` 保留 v6。OR 的另一分支仍独立判断。
   - 旧版的根路径查找可能影响读取同一缓存的白名单或否定根路径。即使该黑名单分支最终被类型条件拒绝，
     仍须隔离这类旧进度。
3. **v8** 适用于任一侧存在以下路径模式的任务。去掉末段后仍含至少一个非 `**` 的段，空段也算。例如 `a/b`、`a/*/*/c`、`a//b/c`、`keep/**/c`。旧进度可能已跳过原始键，或者通过合并空段错误继承其他目录。单段、`**/c` 和只由前导双星号加一个末段组成的模式继续按下列规则选择版本。
4. **v7** 覆盖两类规则。第一类是有能力剪枝的路径白名单，不含 `dir_date`，且黑名单可能隐藏目录并继续下钻。旧进度可能带入多余的列举、失败和剪枝计数。单段 `path != keep` 只能不排除或剪掉整树，因此与白名单 `path == keep` 组合时保留 v2。若黑名单改为 `path != keep and type == dir`，命中时只隐藏目录，仍需 v7。类型排除目录的 `type == file and name == '*.tmp'` 也保留原版本。正向白名单 `path == '**/keep'` 配 `type == dir` 保留 v2。正向黑名单 `path == '**/drop'` 对具名目录要么不排除，要么整树排除，与 `path == keep` 组合也保留 v2。与 `type == dir` 做 AND、改成否定路径、或在无名根上可能只隐藏且白名单能拒绝该根时，仍须按目录行为选版。第二类是任一侧包含绝对日期 `modified ==` 或 `modified !=`，且比较目标在 1970-01-02 UTC 零点以前。
   - 目录大小是无符号 64 位整数，缺失时按零处理。`size < 0` 和 `size > 18446744073709551615`
     均不能隐藏目录。在 glob 只认 `/` 为分隔符的平台，`name != '*'` 和 `extension != '*'`
     同样不能隐藏目录。将其中任一条件与 `type == file` 做 OR，配白名单 `path == keep` 仍保留 v2。
     改与 `type == dir` 做 OR 需 v7。扩展名可以为空，`extension != '?*'` 仍可能命中目录。
     正向模式也检查必需的字面字符。扩展名不含点，`extension == '*.zip'` 不会命中，匹配 zip 应使用 `extension == zip`。
     在只认 `/` 的平台，`name == 'a/b'` 不会命中末段。可匹配零段的前导 `**/` 不要求名称含斜杠。
     例如 `name != '**/*'` 和 `extension != '**/*'` 仍然恒假，但 `extension != '**/?*'` 可能命中空串。
     名称来自最后一个非空段。配 `path == keep` 时，`name == ''` 不能隐藏具名目录，保留 v2，
     `extension == ''` 可隐藏无扩展名目录，需 v7。配 `path != '/'` 时要考虑无名根，前者也需 v7。
     列举不接受名称恰为 `.` 或 `..` 的子项，也不接受 NUL。仅能匹配这些名称的条件不会隐藏目录。
     `[.][.]` 只能匹配两个点，`.*`、`...` 和 `[.a]` 则可能匹配普通子项。
     列举已隐藏以 `.data-mover-` 开头的名称，`name == '.data-mover-*'` 与 `path == keep` 组合保留 v2。
     `name == '*.data-mover-*'` 仍可匹配可见名称。Windows 上名称可能包含反斜杠，
     `name == '**/.data-mover-*'` 也可能匹配可见名称，需 v7。
     此可见性判断同样适用于只要求匹配一个名称的路径。例如 `path != '.data-mover-*'` 配黑名单
     `type == dir` 保留 v2。白名单 `path == keep` 配 `path == '.data-mover-*' and type == dir`
     保留 v4，后者将类型改为 `dir_date == 20240101` 保留 v6。无名根和多个递归段仍要考虑部分匹配。
     Windows 上 `**/` 可以跨越名称内的反斜杠，末段的字符类仍必须有可匹配的字符。
     名称中反斜杠后可以出现点，所以 Windows 上的 `**/.` 也可能匹配可见名称。
     `path != '**/[z-a]'` 配 `type == dir` 在两类平台都保留 v2。
     这只影响列举的进度兼容性。直接调用过滤器仍可判断原始路径。
     字符类按整体和范围判断。`[/-/]` 只含斜杠，`[.-/]` 只含点和斜杠，逆序范围不提供候选字符。
     `[.z]` 允许 z，而 `[.]` 不能匹配扩展名中的任何字符。
     否定字符类先合并排除区间，再检查补集中是否还有可列举的字符。例如排除 U+0001 至 U+10FFFF
     后仅剩 NUL，不能隐藏目录。仅剩点时也无法匹配扩展名。
     白名单能拒绝无名根时，名称也须考虑空串。这些判断同样用于 v9 的目录判定，旧根缓存的隔离仍独立生效。
   - 名称和扩展名只支持等于和不等于。解析器仍接受的大小比较不会命中，不能单独使进度升级。
     黑名单的相对天数比较同时考虑缺值和可表示的秒差。`modified != 7d` 与 `path == keep` 白名单
     组合仍为 v3。若与 `type == dir` 做 OR，目录可被隐藏，需 v7。
   - 在 glob 只认 `/` 为分隔符的平台，非空首段可由一个星号及至多一个任意非分隔字符
     （例如 `?` 或 `[!/]`）覆盖，星号可位于字符前后。正向字符类的区间若覆盖全部可列举字符，
     同样可充当这一位。少一个合法字符就不能保证全覆盖。字符类中的星号不能代表任意长度，连续两个字符类各占一位。
     `[!z-*]` 只匹配一个非分隔字符，`[!z-*]*` 还能匹配后续字符。其他全覆盖例子有 `*`、`?*`、`*?` 和 `*?*`。
     首段命中后，所有后代继承该匹配。正向白名单配 `type == dir` 保留 v2，
     白名单 `path == keep` 配 `path != '?*' and type == dir` 保留 v4。
     字符类、日期、OR 等更高版本规则仍独立适用。
   - `?` 限定长度，`*??` 不能覆盖单字符名称，`*a*` 要求出现 a。这些模式仍可能改变剪枝。
     Windows 上反斜杠也能分隔 glob 路径，单个星号不能覆盖所有对象名称。双星号能跨越分隔符，
     `**` 和 `**/*` 仍覆盖所有名称和空扩展名。
     无名根和原始键的逐项匹配规则不变。
5. **v6** 覆盖其余含斜杠字符类的路径、白名单中位于 OR 内部的 AND 子树下的路径，以及任一黑名单 `dir_date`。
6. **v5** 覆盖其余 `dir_date` 和任意 OR 子树中的 `path`。
7. **v4** 覆盖其余黑名单 AND 下的 `path`，以及黑名单中 `**` 后有后缀的否定路径。
8. **v3** 用于其余引用 `modified` 的黑名单。v2 在时间缺失时可能误排除文件或剪掉目录。
9. **v2** 适用于其余规则。

版本按表达式结构保守选取，与本轮是否实际缺时间、是否发生剪枝无关。
从 v3 起，若任一侧的 `path`、`name` 或 `extension` 模式含 `/`、`\`、`*`、`?` 或 `[`，
指纹还要区分 glob 是否把反斜杠视为分隔符。多段路径已由 v8 / v9 和 v13 区分时沿用原指纹。
若 v14 覆盖这些版本，则仍单独记录分隔符规则。因而即使版本号相同，旧版未区分平台的进度
也可能需要重新扫描。v2 保留原指纹，含平台相关 glob 的 v2 任务须在相同分隔符规则下恢复。
本次重新判定后可保留旧版选择键的任务，若已经用中间版本生成了不同的 v7 或 v9 进度，也要重新扫描。
指纹变化时返回 `ResumeRefusal::Mismatch`，调用方需从头扫描。升级和回退均不能复用不匹配的进度。
检查点编码和没有 DSL filter 的扫描不变。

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
| `size` | 目录保留已提供的大小，缺失时填 `Some(0)`，否则 `size` 条件会退化成放行的 `LazyMatch`。S3 版本化桶上一个 key 一项（P7 C11b）：`size` = 当前版本的大小，`modified` = 最新一条记录的时间；当前已删的 key（最新是删除标记）`size` 取 `None`、`modified` 是删除标记的时间（会命中“最近修改”类条件），**有意保留**这个 `LazyMatch`（用户决定 2026-09-25）：`size` 条件本身从不滤掉标记（表达式里的其他条件照常判断），这样历史迁移会带上大文件的删除记录 —— 标记不带数据；目的端该 key 上没有对象时，重放一个从没拷过的 key 的删除不改任何数据（有对象时重放会把它藏到新标记后面，是否重放由调用方判断） |

**待观察的 `modified` 不能先评估**：`FilterExpression::referenced_fields().modified`
为真时，适配器通过 `TraversalFilter::required_metadata()` 声明 `Timestamps` 依赖。
调用方必须在 `ObservationPlan` 中显式选择 timestamps 模式；`Omit` 在列举前报配置错误，
过滤器不会自动扩大观察计划。`InlineOnly` 仅复用列举信息；`BestEffort` / `Required`
在信息不足时允许额外观察。依赖已由 inline 信息确定的条目立即决策，被过滤的条目不做仅为输出准备的观察；
依赖需要 I/O 时，完成一次选定计划的观察后再决策。候选的 `metadata` 和 `modified`
来自同一份观察结果，两条路径一致。

**最终缺失值按过滤方向处理**：`Required` 要求元数据族可用，不保证其中每个字段存在。
`InlineOnly` 缺少列举时间、或已完成的 timestamps 没有 `modified` 时，过滤器收到最终 `None`，
白名单 modified 条件返回 LazyMatch，黑名单叶子按不命中处理。AND 不能据此排除，OR 的独立分支仍可命中。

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

```text
name == '*.rs' and size > 1048576
modified < 7d
path != '**/node_modules' and extension == ts
modified >= '2024-01-01' and modified < '2024-07-01'
```

连接条件用小写 `and`、`or`，两边留空格。用括号分组。正文中的 AND 和 OR 表示逻辑关系。
名称、路径和扩展名用 `==` 或 `!=` 匹配 glob。类型用这两个运算符比较 `file`、`dir` 或 `symlink`。
大小按字节填写无符号整数，支持 `==`、`<`、`<=`、`>`、`>=`。
时间比较见下文。表达式不支持单个等号、`NOT`、`matches` 或 `contains`。

## Lexer

`Lexer::tokenize` 把输入转换为 `Condition`、`And`、`Or`、`LParen` 和 `RParen`。
字段及其运算符由 `parse_condition` 解析。修改语法时须同步词法分析、解析器及单测。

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

- `modified < 7d` 比较从修改时刻到评估时刻的天数是否小于 7，等于 7 时不命中。
  天数可以是小数，内部保留为 `RelativeDays(f64)`。本例中未来的修改时间也满足条件。
- `modified >= '2024-01-01'` 将修改时间与 2024 年 1 月 1 日 UTC 零点比较，
  包含边界。绝对时间转换为 `AbsoluteEpoch(i64)`，单位为秒。
- `should_skip` 的第四个参数 `now_epoch` 传 `Some(unix_seconds)` 可以固定评估时间。
  遍历调用方使用 `DslTraversalFilter::with_time_anchor(unix_seconds)`。同一轮的包含条件、
  排除条件、全部子表达式和重试应复用同一时间基准。未指定时每次决策读取一次当前时间，
  同一表达式与同一份元数据在不同时刻的相对日期判断可能变化。

`DslTraversalFilter::selection_key()` 返回不含时间基准的有序解析树指纹，可由调用方
持久化用于比较过滤选择。它不合并交换过顺序的布尔表达式，也不能单独证明任务绑定、
元数据计划或 checkpoint 兼容。固定时钟模式的 `TraversalFilter::resume_key()`
另包含时间基准，换窗口会明确拒绝旧 checkpoint；默认实时模式保持原有行为。
真实 Local 测试分别覆盖 unordered／blocks 的窗口命中及换窗口后的拒绝，迁移任务
是否重新枚举和是否清理目标仍由调用方决定。

`FilterExpression::has_relative_time_condition()` 遍历已解析的 AST：任一分支含
`ModifiedValue::RelativeDays` 即返回 `true`，包括当前条目求值时可能短路的分支。
绝对 `modified` 条件和 `dir_date` 返回 `false`。这是保守的结构判定，
不保证具体条目的匹配结果一定变化；解析错误由 `parse_filter_expression` 返回。

## 目录名匹配

`path == '**/2024-01-*'` 按路径拼写匹配，后代可以继承已匹配的祖先。
通配符不验证日期是否合法。需要按日历比较或剪枝时使用 `dir_date` 并核对目录日期提取规则。

## 与遍历的关系

`DslTraversalFilter` 把 DSL 三元组适配为 `TraversalDecision`；backend 只描述条目。
列举可回答的判断按页执行；需要 modified 的条件等时间戳观察完成后再决定。
过滤隐藏条目仍计入 totals；是否下钻、是否继续对子项过滤由同一 decision 决定。

## S3 目录对象（P7 F5）

按 [S3 遍历投影规则](../../docs/architecture/storage-transfer-architecture.md)，
非根键 `p/d/` 的所有可见版本均为零字节时，列为目录 `p/d`，匹配 `type == "dir"`。
任一版本有内容时，父目录块保留文件 `p/d/`，匹配 `type == "file"`，名称为 `d`。
只有另有后代时才同时出现同名目录。此时 `name == "d"` 和 `path == 'p/d'` 均可命中两项，
`path == 'p/d/*'` 不能直接命中该文件。剪掉同名目录仅阻止下钻，文件仍独立过滤。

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
| 路径 glob 与目录日期边界 | 加单测覆盖 `2024-*` vs `2024-01-*` 区别 |
| 大表达式 stack overflow | 平铺链覆盖解析、指纹、短路、祖先、共享释放。括号嵌套仍依赖递归解析，未保证任意深度 |

## 改 filter.rs 时

1. 调 `filter-expert` agent (本项目专设)。
2. 输出契约：`EXPRESSION-PATH / TUPLE-IMPACT / EDGE-CASE / TEST-NEEDED`。
3. 必须在 PR 描述列三元组组合表。
4. 必须加单测覆盖修改的语义。
5. 跑 `make e2e-local` + `cargo test filter::`。

## 拆分候选

后续拆分可按以下职责评估。
- `filter/lexer.rs` — token 化 (~400 行)。
- `filter/parser.rs` — AST 构造。
- `filter/eval.rs` — `should_skip` 三元组实现。
- `filter/glob.rs` — `GLOB_MATCH_OPTIONS` 和路径模式匹配。
- `filter/time.rs` — `ModifiedValue` + 时间表达式。

拆分前调 `architect` agent 出 PLAN，确保不破坏对外 API。
