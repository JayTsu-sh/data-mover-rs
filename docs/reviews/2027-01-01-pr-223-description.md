# fix(traversal) 修正缺失 mtime、组合过滤及子树剪枝，明确 DSL 和断点迁移

## Summary

```text
遍历候选
├─ 等待已请求的观察结束，区分缺值与待补查
├─ 黑名单决定是否隐藏，只有整树排除证据才停止下钻
│  └─ 跳过父目录后，按同一日期祖先复核路径和日期
└─ 白名单决定保留和下钻，仍可能命中的子树继续过滤
```

最终缺失 mtime 时，白名单的 modified 叶子宽松保留，黑名单的该叶子无法排除，独立 OR 分支仍可排除。
黑名单 AND 两侧都要能排除整树，OR 任一侧即可。目录被隐藏时仍检查能否按白名单剪枝。
否定路径要考虑后代反转，原始键中的空段不能合并。日期祖先复核跳过只影响当前项的分支。

### should_skip 组合表

下表输入均为缺失 mtime 的 `keep`。三元组分别表示跳过当前项、继续下钻、对子项过滤。文件没有子项。

| 类型 | 白名单 | 黑名单 | 三元组 | 预期 |
|---|---|---|---|---|
| 目录 | 无 | `path == keep and modified < 7d` | (false, true, true) | 时间不足以排除，保留目录并检查子项 |
| 目录 | `path == keep` | 无 | (false, true, false) | 整树放行 |
| 目录 | 无 | `path == keep and type == dir` | (true, true, true) | 隐藏目录，仍检查后代文件 |
| 目录 | `path == other` | `type == dir` | (true, false, false) | 白名单拒绝整树，停止下钻 |
| 文件 | `path == keep` | 无 | (false, false, false) | 交付文件 |
| 文件 | 无 | `modified < 7d` | (false, false, true) | 时间不足以排除，交付文件 |
| 文件 | 无 | `type == file` | (true, false, true) | 跳过文件 |
| 文件 | 无 | `path == keep` | (true, false, false) | 跳过文件 |

本次没有引入 (true, true, false) 分支。隐藏目录后只要继续下钻，就继续过滤子项。

## Tracking

- [#214](https://github.com/JayTsu-sh/data-mover-rs/issues/214) 覆盖缺失修改时间。访问时间 accessed 另行交付。
- [#219](https://github.com/JayTsu-sh/data-mover-rs/issues/219) 覆盖组合判断、剪枝及进度兼容。
- [过滤契约](../../.claude/docs/filter-dsl.md) · [观察设计](../architecture/storage-transfer-architecture.md) · [验证记录](2027-01-01-pr-223-r10-fix.md)

## Change classification

- [x] Bug fix
- [x] Performance
- [x] Breaking change
- [x] data-mover-rs

影响 traversal 和使用 DSL 的调用方。公开 Rust 接口、存储协议、断点编码和无过滤扫描保持不变。无跨库代码修改。

## Compatibility

| 需检查的配置 | 升级和回退时的处理 |
|---|---|
| 白名单和黑名单中的 path | 只允许 `==`、`!=`。`path < 'x'` 和 `path >= 'x'` 将返回 InvalidFilterExpression，需按原意改写。 |
| `modified > 00010101` | 旧 PR 按 10101 天，新版按公元 1 年 1 月 1 日。刚修改的文件从跳过变为选中。两版均能启动，若原意为天数请写 `10101d`。 |
| 其他长数字 | 含引号或前导零的八位及以上纯数字只接受合法的八位 YYYYMMDD。`00000030` 若用于大小比较且表示天数，改用 `30d`。`20240231` 需修正。`20240229` 仍有效。 |
| 显式加号 | `modified > +20240101` 旧版可能误读为绝对日期，中间版当成相对天数，`modified != +20211011` 可静默改选。现在带加号且数字部分至少八位的正整数字面量在六种比较下均报错，含引号同样。日期去掉加号并核对原意，例如 `modified != 20211011`。仅对 `<`、`<=`、`>`、`>=` 用 `20240101d` 表示天数。`==` 拒绝相对天数，`!=` 配相对天数对有修改时间的项恒假。 |
| UTC 和元数据 | 绝对日期相等或不等按 UTC 自然日判断，纪元前负秒向下取整。引用 modified 时须显式启用时间戳，Omit 会在列举前报错。InlineOnly 不补查。 |

断点绑定有序表达式、语义版本和适用的 glob 分隔符规则。版本由高到低，v14 优先隔离混合白名单外层 AND 的剪枝变化，v13 隔离 Windows 上去掉末段后仍含非双星号段的路径，v9 隔离受影响的前缀和祖先缓存，v8 隔离多段路径空段，v7 隔离隐藏目录后的剪枝计数和纪元边界，v6 至 v4 覆盖其他受影响的日期、路径和组合，v3 覆盖剩余 modified 黑名单，其他为 v2。详见[逐项选版规则](../../.claude/docs/filter-dsl.md#续扫兼容性)。

同为 v2 时，`00010101` 解析树变化也会改变指纹。Linux 下 `path == a` 配 `size < 0`、`name == '.data-mover-*'`、`name != '*'` 或 `extension != '*'` 可保留原 v2，改配 `type == dir` 需 v7。使用过中间版本的 v7 或 v9 断点也可能需要重扫。

Windows 上 glob 将两种斜杠都当分隔符，对象的真实目录仍只按 `/` 划分。旧版可能剪掉名为 `a\b` 的目录，漏交 `a\b/c`。从 v3 起，任一侧的 path、name 或 extension 含 `/`、`\`、`*`、`?` 或 `[` 时，若版本本身尚未区分平台，指纹会额外绑定分隔符规则。v14 覆盖多段路径原本的 v8、v9 或 v13 时也要绑定。升级和回退都可能需要重扫，即使留在同一平台。中间版 v10 至 v12 的指纹若与目标版本不同也须重扫。v2 保留旧指纹，使用平台相关 glob 时仅在相同分隔符规则下恢复。

混合白名单的外层 AND 现在也保留路径证据。例如 `(name == extra or path == keep) and path != drop` 需 v14，旧版可能已经计入多余列举或失败。将末项改为 `path != '[z-a]'` 时仍选 v5，但字符类会触发分隔符绑定，旧版未绑定的 v5 断点会被拒绝。

遇到不相交的固定前缀或可能被跳过的完整 OR 也须核对。例如 `type == file and (path == keep or path == logs)` 现在选 v14，避免在 drop 下多列举。交换 AND 两侧后，旧版已能剪枝，仍选 v5。两种写法都不再进入 drop。没有 OR 的独立 AND 顺序行为未变。

## Evidence

- 修复前，64 层日期祖先与 128 个名称或独立路径条件触发 16,448 次节点访问。修复后为 64 次。
- 两种顺序分别按独立清单验证正常、取消和双向恢复。原先 size、name 和 extension 三类恒假条件的 12 次跨版误拒绝已消除。空名称、空扩展名和字符类按各自匹配范围判定。存在决策或计数差异的对照仍须拒绝。
- 两种顺序、四种路径和 AND 换序共 16 次不可读目录验证。不会列举已拒绝的深层目录。单会话内无重复，跨会话可重放。

## Verification

本地 `38b3f243` 的过滤专项 348 项、恢复及相关模块 144 项通过，44 项并发组合连续五轮通过。完整 `make ci` **未通过**，工作区顶层 2,801 通过、1 失败、74 忽略。唯一失败为已有的 Local 等长覆写检查，独立复跑 20 次失败 2 次。示例和 Local E2E 已另行补跑通过。

验证详情见[本地验证记录](2027-01-01-pr-223-r10-fix.md)。[Linux 和 Windows 编译检查](https://github.com/JayTsu-sh/data-mover-rs/actions/runs/53065568874)及 [Windows 原生检查](https://github.com/JayTsu-sh/data-mover-rs/actions/runs/53065568901)仅对应 803f9563。新候选仍需远端检查、设备故障验证、消费者验收和正式性能证据。

## Merge Danger

**Door** · Two-way。可回退代码。回退前必须重新核对表达式、交付清单和进度。

**Blast Radius** · Traversal。选集、列举请求、失败数和恢复重放均可能受影响。

## Rollout and rollback

1. 两个方向都先用目标版本解析配置，检查长数字的原意、时间戳计划和路径算符。保留原配置、二进制和原断点。
2. 用相同目录和时间基准旁路全扫，比较交付清单、列举、过滤、剪枝、失败和重复计数。确认差异后分批切换。
3. 若出现 `ResumeRefusal::Mismatch`，使用独立进度从头扫描，禁止修改旧指纹强行续扫。消费端按稳定标识处理重放。发现非预期差异时停止扩量，按相同步骤回退。
