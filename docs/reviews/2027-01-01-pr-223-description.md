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

- [#214](https://github.com/JayTsu-sh/data-mover-rs/issues/214) 覆盖缺失修改时间。访问时间 accessed 另行交付。本次不新增字段，库端修复无需等待 deepsync-rs 的 Web 字段接入。下游升级依赖时按下表校验已保存的过滤条件和重扫影响。新增 accessed 的入口需由 Web 和前端另行配套，本轮未验证下游部署。
- [#219](https://github.com/JayTsu-sh/data-mover-rs/issues/219) 覆盖组合判断、剪枝及进度兼容。
- [过滤契约](../../.claude/docs/filter-dsl.md) · [观察设计](../architecture/storage-transfer-architecture.md) · [前期验证记录](2027-01-01-pr-223-r10-fix.md)

## Change classification

- [x] Bug fix
- [x] Performance
- [x] Breaking change
- [x] data-mover-rs

影响 traversal 和使用 DSL 的调用方。公开 Rust 接口、存储协议、断点编码和无过滤扫描保持不变。backend-local 同步修正 Windows test-support 下的 FileExt 导入，Windows 工作流增加定向遍历测试。

## Compatibility

| 需检查的配置 | 升级和回退时的处理 |
|---|---|
| 白名单和黑名单中的 path | 只允许 `==`、`!=`。`path < 'x'` 和 `path >= 'x'` 将返回 InvalidFilterExpression，需按原意改写。 |
| `modified > 00010101` | 旧 PR 按 10101 天，新版按公元 1 年 1 月 1 日。刚修改的文件从跳过变为选中。两版均能启动，若原意为天数请写 `10101d`。 |
| 其他长数字 | 含引号或前导零的八位及以上纯数字只接受合法的八位 YYYYMMDD。若 `modified` 的 `<`、`<=`、`>`、`>=` 比较中用 `00000030` 表示天数，请改用 `30d`。`20240231` 需修正。`20240229` 仍有效。 |
| 显式加号 | `modified > +20240101` 旧版可能误读为绝对日期，中间版当成相对天数，`modified != +20211011` 可静默改选。现在带加号且数字部分至少八位的正整数字面量在六种比较下均报错，含引号同样。日期去掉加号并核对原意，例如 `modified != 20211011`。仅对 `<`、`<=`、`>`、`>=` 用 `20240101d` 表示天数。`==` 拒绝相对天数，`!=` 配相对天数对有修改时间的项恒假。 |
| UTC 和元数据 | 时间值的外引号不成对或值内含引号（如 `7'd`）会返回 `InvalidFilterExpression`。绝对日期相等或不等按 UTC 自然日判断，纪元前负秒向下取整。引用 modified 时须显式启用时间戳，Omit 会在列举前报错。InlineOnly 不补查。 |

断点绑定有序表达式、语义版本和适用的分隔符规则。保留主线未受影响的 v2 键，受影响规则统一使用 v15。PR 中间版本 v3 至 v14 的断点需要重扫。解析树发生变化的配置即使仍为 v2，也可能需要重扫。详见[续扫兼容性](../../.claude/docs/filter-dsl.md#续扫兼容性)。

- **版本变化**　黑名单中与其他字段通过 AND 组合的 modified、任一 dir_date、纪元边界日期相等和不等比较、可能混合局部拒绝和整树拒绝的白名单 OR 路径、斜杠字符类及受影响的复合剪枝需重扫。单独排除 `modified > 7d` 或 `modified > 7d or type == file` 保留 v2。
- **保留进度的组合**　仅比较修改时间的黑名单区间 `modified >= '2024-01-01' and modified < '2024-07-01'` 共用一次观察，保留 v2。白名单 `path != '[a-z]' or path == a` 也保留 v2。右侧换为 `name == a` 或 `path != '/'` 则需重扫。
- **黑名单组合**　无白名单时，`path == keep or type == dir` 保留 v2。交换顺序后会在 keep 新增剪枝，必须重扫。若首项为 `path == '/'`，它也会覆盖无名根，后接 `or type == dir` 不改变剪枝。仅作用于文件的 `type == file and path == keep` 保留 v2，改用 `path == '*.log'` 则仍要隔离平台。
- **两张列表同时使用路径**　白名单为 `path != keep`、黑名单为 `path == keep or type == dir` 时，首项已排除白名单能剪掉的子树，保留 v2。两边同时交换 `==` 与 `!=` 也保留。将黑名单的 `type == dir` 放到首位则需重扫。分析不证明任意两种 glob 等价。
- **无名根**　黑名单为 `type == dir` 时，白名单 `name == '' and path == keep` 在具名目录上短路，根也不会被剪，保留 v2。把正向路径改为 `path != '/'` 会剪根，需重扫。
- **独立 AND**　黑名单为 `type == dir` 时，白名单 `type == file and path == keep` 在目录上短路，保留 v2。交换为 `path == keep and type == file` 后会剪掉 drop，改为 v15。右支含目录日期时也会继续核对整树证据。例如白名单 `type == file and dir_date <= 20240301` 在目录 `20240501` 上从 (true, true, true) 变为 (true, false, false)。含 OR 的 `type == file and (path == keep or path == logs)` 也剪掉 drop，需重扫。
- **跨平台**　两张列表中的 name、extension 和 path 只要有平台敏感 glob，就绑定分隔符规则，包括原本为 v2 的规则。旧键无法证明来源平台，升级时即使在原平台也需重扫。例如 S3 对象 `a\b.log` 能命中 Linux 上的 `name == '*.log'`，Windows 上的 glob 将反斜杠视为分隔符，无法命中。两端不得交换这类进度。普通名称及不含反斜杠的正向字符类如 `[a-z]` 本身不触发重扫。

## Architecture review

过滤表达式负责分析目录短路及分隔符依赖，遍历适配器据此生成单一选择键。检查点层继续校验当前格式和计划绑定。无需在通用调度器、存储协议或各 backend 中分散实现 DSL 规则。

## Verification

本轮在 Linux 上验证代码提交 `b16467bc`，对照主线 `d59faa76` 和修复前的 `d3a01187`。

- **过滤与恢复**　工作区中的 traversal 测试通过 710 项，忽略 5 项。深目录检查点测试通过。补充日期 glob、闰日、无效日期及其子文件的边界对照。
- **平台与断点**　Windows GNU 库交叉检查通过，Linux 上的 Windows 分隔符模型定向测试通过 22 项。原 7,801 组规则的跨平台同键异决策从 17 组降至 0，另 1,080 组补充规则从 222 组降至 0。内存 S3 以 Blocks 和 Unordered 实际读写断点，268 次成功恢复，前后清单合并后没有遗漏，186 次按预期拒绝。未执行原生 Windows 与真实 S3 之间的迁移，也未做真实存储故障注入。
- **检查范围**　格式、架构守卫、功能组合、严格 Clippy 及大文件审计通过。示例构建与本地端到端测试单独补跑通过。没有在新提交上运行远端 CI。
- **完整 CI 未通过**　工作区顶层共 2,806 项通过、1 项失败、74 项忽略。失败项 `transfer::tests::a_second_concurrent_transfer_is_refused_at_prepare` 期望一个请求成功，实际两个都成功。单独运行 30 次，在当前提交失败 4 次，在修复前提交失败 1 次。本次未改传输逻辑。

## Merge Danger

**Door** · Two-way。可回退代码。回退前必须重新核对表达式、交付清单和进度。

**Blast Radius** · Traversal。选集、列举请求、失败数和恢复重放均可能受影响。

## Rollout and rollback

1. 两个方向都先用目标版本解析配置，检查长数字的原意、时间戳计划和路径算符。保留原配置、二进制和原断点。
2. 用相同目录和时间基准旁路全扫，比较交付清单、列举、过滤、剪枝、失败和重复计数。确认差异后分批切换。
3. 若出现 `ResumeRefusal::Mismatch`，使用独立进度从头扫描，禁止修改旧指纹强行续扫。消费端按稳定标识处理重放。发现非预期差异时停止扩量，按相同步骤回退。
