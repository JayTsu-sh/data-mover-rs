# 元数据协商（拷贝带什么、谁能否决）

> 场景：要打开或关闭 ACL / xattr 的拷贝、排查 S3→S3 object tags 为什么没带上、给新 backend 声明能力。
> 代码：`crates/transfer/src/transfer/model.rs`（请求）· `crates/transfer/src/transfer/engine/negotiation.rs`（协商）·
> `crates/metadata/src/metadata/compile.rs`（规划）· `crates/metadata/src/metadata/mod.rs`（应用）·
> `crates/storage-core/src/storage/roles/metadata.rs`（元数据角色）·
> `crates/storage-core/src/storage/copied_metadata.rs`（目的端能力）。

## 默认复制规则与当前 ACL 策略

- **should**（要拷什么）由调用方给 —— terrasync-rs 的命令行 —— 对 data-mover 是用户输入，
  但**用户输入错误由上层处理**：data-mover 从不因「要了做不到」而失败。
- **can**（能不能拷）由两端自己的能力决定：源端能不能读（can scan）、目的端能不能存（can copy，
  依据源端的元数据自动适配，精度降低等损失只记在报告里）。**先看 can，再看 should。**
- **should scan ≡ should copy**：扫描不要的是浪费，要了没扫到的也拷不了 —— 同一个输入。
- 两端都能 → 真的去读、去写；**读或写失败就是失败**：该文件失败，但先把其余族都应用完，再一次性
  列出所有原因。任一端不能 → 不读、不写、报告里记原因，不算失败。
- mtime 必拷（S3 目的端除外，那是目的端的「不能」）。xattr 是一个功能，不按名字挑。
- object tags 在 S3→S3 时必拷，其他 backend 组合不适用，不是调用方配置项。

## 必须复制 vs 可配置

这条界线**由类型表达**，不需要额外的标记：

| | 谁决定 | 在哪 |
|---|---|---|
| **基线**：ownership、mode、timestamps(mtime) | backend 声明，调用方**关不掉** | `Metadata::copied_metadata_observation_plan()` |
| **可选功能**：ACL、xattrs | 调用方开口才带 | `CopiedMetadataRequest::with_acl()` / `with_xattrs()` |
| **S3 对象语义**：object tags | S3→S3 自动带，其他组合省略 | `Storage` 根据两端已连接 backend 推导 |

**`CopiedMetadataRequest` 里没有的，就是关不掉的。** 加一个可选功能 = 给这个结构加字段。
atime / ctime 任何情况下都不拷；ctime 只作为观察里的 `changed` 变更证据。
自动拷贝和从扫描结果生成拷贝计划共用 `compile_copied_metadata_plan`。目标可存 mtime 且策略为
`AllowKnownLoss` 或 `RequireExact` 时，部分时间值缺 mtime 会在规划阶段报永久协议错误。
若观察已记录时间族失败且仍缺 mtime，所有请求该族的拷贝策略（含 BestEffort）均保留失败原因和重试属性。
S3 缺 Last-Modified 的全空值仍按无可拷时间处理。通用元数据规划若丢弃了所有可写时间，
保留损失报告并省去空时间写入。目标时间族为 `NotApplicable` 且源端只有 ctime 或时间全空时，
三种拷贝策略均报告 `NotApplicable`，无损失也无跳过。

Object tags 是独立的元数据族，不等同于 S3 `x-amz-meta-*` 用户自定义元数据，也不映射为文件系统 xattrs。
S3→S3 时，源端用本次传输选定的版本读取 `GetObjectTagging`，目的端按兼容配置声明能否存储；其他组合
不读取、不写入。S3 目的端不支持 tags 时，即使它仍存储其他族，也不读取源 tags，报告
`DestinationCannotStore`。
空标签集也需要应用，用来清除目标旧标签；读写失败仍使文件失败。single PUT / native single copy
先缓冲标签，在对象发布后写入，因此此时的标签写失败发生于 Publish，并报告目标可能已改变。

## 无源 mode 时的创建默认值

Linux Local、NFS、HDFS 在源没有可用 mode 时，新建数据文件以 `0644`、目录以 `0755` 为默认值；
Linux Local 显式修正本次新建条目的 umask 过滤结果，不改已有条目。HDFS Direct 也显式传入 `0644`。
这是创建行为，源元数据仍由既有协商计划在后续阶段应用，可用的源 mode 决定最终权限。
若可信的已编译计划会应用源 mode，Linux Local 新建数据文件及 NFS/HDFS 数据 stage 先以私有 `0600` 创建，
避免写入期间扩大源数据可见性；没有可用源 mode 时才从 CREATE 起使用 `0644`。

内部检查点不使用数据文件默认值，权限策略保持现状：NFS 检查点 `0600`；Local 旧版指针跟随 umask、
HDFS 旧版检查点为 `0644`；可能存有原始源片段的 v2 检查点均从创建时即为 `0600`。

## 要了一个可选功能之后

ACL/xattr 的判定点是 `src/transfer/engine/negotiation.rs` 的 `optional_policy()`（要 → 规划期
`BestEffort`，不要 → `Omit`）；tags 用同一规划机制，但“要不要”由是否 S3→S3 自动推导。之后均由
`src/metadata/compile.rs` 的规划器按两端能力裁决。

| 情形 | 不要 | 要 |
|---|---|---|
| 两端都能，精确 | 不读不写 | 拷 |
| 两端都能，有损（精度降低、只保留 mode 等） | 不读不写 | 拷，损失记进报告 |
| 源端读不了 | 不读不写 | 普通文件 ACL 目标可安全写入时使用保守 ACL 并报告 `SourceUnavailable`；其他族按能力跳过 |
| 目的端存不了 | 不读不写 | 跳过：outcome `Unsupported`，`skipped()` 记 `DestinationCannotStore` |
| 两端都存但 ACL 编码不同 | 不读不写 | 普通文件自动映射受支持的 POSIX/NFSv4 权限并报告未复制项；不支持的映射使用目标模型的保守 ACL 并报告原因 |
| 源端**读失败**（GETACL 报错） | — | **文件失败**（`SourceObservationFailed`，带 class） |
| 目的端**写失败**（能力位为真但 SETACL 被拒） | — | 其余族照常应用，**文件最终失败**并列出所有失败的族 |
| 应用期**取消** / **会话级失败** / **整批失败** | — | **立即停止**并失败 |
| 不适用（symlink 上的 ACL） | 跳过 | 跳过 |

**跳过的原因**：`MetadataApplicationReport::skipped()`（经 `TransferOutcome.metadata`；文件失败时在
`MetadataApplicationFailure::report()` 里同样有）逐族给出 `SkippedFamily { family, reason: RefusalCause }`，
Display 如 `ACL skipped: the source cannot read it`。不变式：outcome 为 `Unsupported` 的族在 `skipped()`
里恰有一条，其余族没有（不要的 `OmittedByPolicy`、不适用的都不算跳过）。产生跳过的只有规划器
`compile.rs::unavailable()` 与「目的端什么都不存」的 `compile_nothing_stored_plan`。两端都不能时记源端（先查源端）
—— 目的端什么都不存时例外：不读源端，记目的端。要了却没发观测（`NotRequested`，拷贝路径上不会
发生：要的功能一定以 `BestEffort` 观测）记 `NotObserved`，不进 `skipped()`。

`MetadataPolicy`（`RequireExact` / `AllowKnownLoss` / `BestEffort` / `Omit`）在
`metadata` 模块里，给基线族与直接调用 `compile_metadata_plan` 的代码用；**不再出现在拷贝请求里**。

## ACL 自动复制与错误报告

`CopiedMetadataRequest::with_acl()` 选择 ACL 复制，后端自动处理本地 ACL 或普通文件的
POSIX/NFSv4 映射。`TransferOutcome.metadata` 中的 `acl_copy_report()` 返回未复制项，
包括源 ACE 序号、主体、权限或标志掩码与原因；应用失败时同一报告可从
`MetadataApplicationFailure::report()` 取得。实际读取、写入或读回验证失败仍返回错误。

跨模型只映射受支持的当前普通文件 rwx，保持 DENY 顺序并使用独立求值器验证；
不能证明时使用显式拒绝数据访问的 ACL，并通过 `AppliedConservativeAcl` 与报告提示。
数字身份和组解析是否一致无法由本库验证，跨模型报告会明确提示。身份不保留时不会声称
等效；目录只使用原生复制。NFS ACL 写入后读回最终候选并验证，owner/mode 先于 ACL。

完整性比对独立提供 `IntegrityPlan::with_required_acl()` 与 `with_acl_equivalence()`；
其 `acl_scope()` 说明比较范围。NFSv3 POSIX ACL 需要 NFSACL 扩展。具体可表达范围与
真机证据见 [四组合实现验收报告](../../docs/reports/2026-10-28-nfs-acl-four-way-validation.md)。

## 否决链（按发生顺序）

1. **should** —— 不要的功能连观测都不发（默认）。
2. **源端能不能读** —— 要的功能以 `ObservationMode::BestEffort` 叠加到 backend 的基线 plan 上；
   backend 用 `MetadataObservation::Unsupported` 说「读不了」（进 `skipped()`，带 `SourceCannotObserve`），
   `NotApplicable` 只说「这一条没有」（symlink 上的 ACL，不算跳过），`Failed` 说「读失败」。
   CIFS 源的 xattr 是 `Unsupported`（smb-rs 领域 API 没有 EA 查询，上游请求 S2）。
   S3 源（K8）：拷贝基线是 mtime（对象自己的 `Last-Modified`，秒精度，与 ETag / version 出自同一个 HEAD
   并校验仍是被描述的那个对象，换了就 `Conflict`；服务端没给就 `modified: None`，**绝不用拷贝时刻**；
   不看 legacy `x-amz-meta-last-modified`）；owner/mode 是 `NotApplicable`（对象没有，无损失）；
   要了 ACL / xattr 是 `Unsupported`（`skipped()` 记 `SourceCannotObserve`）；tags 按兼容配置支持，
   读取时携带选定的 version id。
3. **目的端能不能存** —— `CopiedMetadataTarget`：`timestamps`（`Stored(精度)` / `NotStored`）、`ownership`、
   `acl`、`xattrs`、`tags`。
4. **规划期交叉** —— `compile_copied_metadata_plan` 按上表裁决。
5. **应用期** —— 服务端可以在能力位说 yes 之后仍然拒绝：该文件失败（先应用完其余族）。

**目的端不存本次请求涉及的任何族**：先把未请求的可选能力排除，再检查 `stores_nothing()`；不读源端 ——
没有哪个源端的值能改变结果，省掉每文件一次 stat —— 直接由 `compile_nothing_stored_plan` 把每个要的族
（基线的 owner/group/mode、mtime，调用方要的 ACL / xattr，以及 S3→S3 自动选择的 tags）记成
`skipped()`，原因
`DestinationCannotStore`。报告如 `timestamps skipped: the destination cannot store it`。此前 S3 目的端没声明
target，整段元数据无声跳过、连报告都没有。只存一部分的目的端若 `NotStored` mtime，走正常观测路径，
mtime 按 `BestEffort` 规划 → 同样记跳过，不让文件失败。
S3 目的端支持 tags 时，只有源端也是 S3 才进入绑定版本的观测与应用；其他源端走无 tags I/O 的路径。
源端没有拷贝基线时整段跳过、没有报告 —— K8 之后只剩非 unix 的 Local 源。

**已知不一致**（后续单独 commit，需 FAS2750）：同样声明 `CopiedOwnershipTarget::Unsupported`，CIFS 目的端的
owner/group/mode 记成**损失** `OwnershipModeDropped`（走 `OwnershipTarget::NotApplicable`），S3 目的端记成
**跳过** `DestinationCannotStore`。统计「没带上的」要同时看 `loss_report()` 与 `skipped()`。

## 各 backend 的能力

| backend | owner/group（源端读；目的端另注） | ACL | xattrs | 依据 |
|---|---|---|---|---|
| NFS | v3 数字；v4 字符串，nfs-rs 映射不了的名字走「只有 mode」（`OwnerAndGroupUnmapped`，见 `storage-nfs.md`） | NFSv3 实际探测 NFSACL 扩展后报 `Posix`；v4 协商到后报 `NfsV4` | nfs-rs 0.8.4 永远报未协商 | `mount.capabilities().posix_acl` / `.acl` / `.named_attributes` |
| Local | unix 下数字（作目的端时逐文件问能不能设这个 owner，见下节） | unix 下 `Posix` | unix 下支持 | 非 unix 整体不参与拷贝 |
| CIFS | 读不到（`NotApplicable`） | `WindowsSecurityDescriptor`（只保留 account 类 ACE） | 不支持 | `cifs/metadata.rs` 的 decode 只认这一种 |
| HDFS | 字符串，走「只有 mode」（`OwnerAndGroupDropped`） | 不支持 | 不支持 | 观测侧也一律 `unavailable` |
| S3（源端） | 没有（`NotApplicable`）；mtime 读 `Last-Modified`（秒） | 读不了 | 读不了 | 每文件一次绑定身份的 HEAD |
| S3（目的端） | 存不了（跳过，`DestinationCannotStore`） | 存不了 | 存不了 | mtime `NotStored`；tags 按兼容配置支持 |

Tags：S3 两端按兼容配置读写，Local / NFS / HDFS / CIFS 目的端均声明 `Unsupported`。

目录对象（S3 键 `p/d/`，P7 F5）不是元数据问题而是能不能存的问题：只有 `NamespaceCapabilities::directory_objects`
为真的目的端（S3）能存；文件系统目的端由 `transfer::directory_object_action` 判定无操作 / 跳过，引擎在 Preflight
拒绝（`Unsupported`），元数据计划根本不会走到。S3 目的端上 > 5 GiB 或大小未知的目录对象同样由它（传目的端 `Storage`）
事先答跳过（`DIRECTORY_OBJECT_TOO_LARGE_REASON`，D13）。

### 目的端没有 chown 特权（K5，Local）

用户规则（2026-09-24）：**自己的文件不报损失，按文件比对 owner**。Local 目的端连接时读一次本进程的事实
（`staged/owner_privilege.rs`，rustix）：Linux 上**只看有效集里的 `CAP_CHOWN`**（euid 0 本身不够 —— 丢了能力的
容器里的 root 照样被拒；读不到能力时才退回看 euid 0）→ 什么 owner 都能设；否则只能设「uid 是自己、gid 是自己
所在的组（egid 或附加组）」。无论哪种，id 必须在本 user namespace 的 `/proc/self/{uid,gid}_map` 里（rootless
容器里映射外的 id 内核直接 `EINVAL`）。协商在观测到源端 owner 后逐文件问
`StagedDestination::may_set_owner(uid, gid)`（默认 `true`，其他 backend 不变）：

| 情形 | 结果 |
|---|---|
| 能设（特权，或自己的文件、自己的组） | 精确拷 owner/group/mode，无损失 |
| 不能设 | `OwnershipTarget::NotPermitted`：只拷 mode，**去掉 setuid / setgid**（文件归写入者所有），损失 `OwnerAndGroupNotPermitted`；不因此失败 |

之前非 root 拷别人的文件会发 chown、收 EPERM，**整个文件失败**。真机（uid 1000）：`/etc/hostname`（root）、
m1-source NFSv3 文件 → Local 均成功并报该损失；`/usr/bin/passwd`（`-rwsr-xr-x root`）拷成 `-rwxr-xr-x 1000`；
自己的文件无损失。NFS 目的端的 root_squash 同类问题尚未处理（需真机确认）。

偏保守的角落（报损失，从不失败）：uid 是自己但 gid 不在所在组时，整族按 `OwnerAndGroupNotPermitted` 记、
set-id 也去掉，尽管 uid 实际留住了；内核还允许 chgrp 到文件**当前**的 gid（从 setgid 父目录继承来的组），
这里不认。能力在连接时读一次：之后凭据变少会回到「写被拒、文件失败」，不会静默出错。
专家接口 `with_metadata_plan` 给的 `Numeric` 不经这一步，调用方可自己问 `may_set_owner`。

## 两条必须记住的不变式

1. **顺序：mode 先于 ACL。** 写 permission bits 会重算 ACL（POSIX 的 mask 条目；NFSv4 上多数
   服务器包括 ONTAP 由 mode 重建整个 ACL）。`compile_metadata_plan` 的编译顺序就是应用顺序，
   所以 `compile_ownership` 必须排在 `compile_acl` 之前；替换 ownership 的那个 `Mode` mutation
   插在**队首**。由 `acl_is_applied_after_the_mode_that_would_rewrite_it` 与
   `the_mode_that_replaces_ownership_is_applied_before_the_acl_too` 看守。
2. **续发不能靠重排实现。** 某一族被拒后（记下，继续应用其余族），批量路径重发**所有尚未应用的**、
   去掉被拒那一条：`pending[completed..failed_index] ++ pending[failed_index + 1..]`
   （`MetadataPlan::resume_after`）。不能从 `failed_index + 1` 续 —— backend 可以在动手前整批拒绝
   （Local 的预校验就是，`completed = 0` 而 `failed_index > 0`），那样前面的族会被静默跳过。
   也不是把被拒的族挪到队尾凑成一批 —— 那会让 ownership 跑到 ACL 后面，重新制造第 1 条要防的
   静默覆盖。
   Local 和 NFS 绑定批次预检同时检查 `created` 和 `changed`，无论两者顺序如何，
   `failed_index` 都指向首条包含任一非法时间字段的变更，
   `completed = 0`、`write_unconfirmed = false`。此预检可能早于身份检查，重试仍须核对原绑定。
   绑定类型不支持时仍按整批失败处理。
   字段约定见 `crates/storage-core/src/storage/roles.rs`，续发测试见
   `crates/metadata/src/metadata/stage_tests.rs`。

**应用期失败的规则**（用户，2026-09-23）：**任何一族写失败都意味着该文件拷贝失败**，但一个文件的
所有族都先应用完，再把失败一次性报出（`MetadataApplicationFailure::failures()`，Display 逐条列出）。
以下情况立即停止，因为后续写入无法成功或结果不可信。
- **取消** —— token 已触发，或 backend 报 `Cancelled`（含服务端的 `STATUS_CANCELLED`）；被打断的请求
  可能报成别的类别，所以两者任一即算。该族保持规划期结果，不记 `Failed`。
- **写入结果未确认** —— 取消优先。否则报告 `WriteUnconfirmed`，以 `failed_index` 标记失败项，
  保留 `completed` 条已确认的前缀，并停止重发或发送后续变更。
- **会话级失败**（`StorageRoleFailure::Session`）—— 会话断了，后面每一次写都会跟着失败。
- **整批失败** —— backend 用 `MetadataBatchFailure::whole_batch(len, completed, error)`
  报告，即 `failed_index == len`：不归属任何一条 mutation。Local 的 stage 打不开、`spawn_blocking`
  丢失、以及 durable **屏障 `sync_all` 失败**走这里。记在**最后一条已应用但未落盘**的族上
  （`completed - 1`；一条都没应用时记第一条），该批次一个都不标 `Applied`。

明确拒绝的变更（`is_refusal`）会计入失败，剩余的族按顺序续发。

`MetadataFailurePolicy::PublishData` 仅在元数据错误归类为 `Refused` 时继续校验和发布暂存内容。
后端报告单项结果未确认、整批失败、会话丢失或取消时，传输引擎停止发布暂存内容。
Direct 已写至最终位置，非取消错误下仍可校验数据并报告数据完成。整项仍报元数据失败。

`Metadata::supports_bound_metadata(kind)` 按类型声明能力。角色层 `apply_bound_entry` 接收预期类型和身份。Linux 本地和 NFS 支持目录和软链接，其他 Unix 本地只支持目录。链接写入仅作用于链接自身，调用方须在完成后复核当前名称。

**已发布目录的身份绑定写入**由 `MetadataPlan::apply_bound_directory` 调用后端。
后端解析当前目录名，并使用通过身份检查的同一对象引用写入。Local Unix 使用文件描述符，
NFS 使用文件句柄。绑定写入仅在属性明确被拒时继续，身份冲突、取消和结果不明会停止整项，
保留已确认的写入前缀。调用方用 `verify_published` 再核对当前路径和结果。

**Local 在拒绝处不跑屏障**（`apply_local_batch`）：任何拒绝都让文件失败，默认停止发布。
续发的批次以屏障结束并覆盖整个文件。若在拒绝处跑屏障且它失败，调用方会收到整批失败，丢失该次拒绝。
（`7dec6c7` 曾为「被容忍的拒绝落在最后一条」而在拒绝前跑屏障；应用期不再有容忍，这个理由不在了。）

看守：`src/metadata/stage_tests.rs`（续发、二次拒绝、整批失败三形态、会话断、取消）、
`a_failed_metadata_barrier_is_not_absorbed_by_a_best_effort_family` 与
`a_refused_family_fails_the_item_after_the_rest_is_applied`（expert API + 真 Local stage）、
`a_refused_setacl_stays_entry_scoped_and_only_a_lost_connection_does_not`（NFS 的拒绝必须是 Entry 级，
否则会被当成会话失败而提前停止）。

**CIFS** 仍按顺序逐条写入属性。时间戳 SET 结果未知或写入句柄未确认关闭时，`MetadataBatchFailure` 保留
已确认前缀及时间戳的失败索引，标记 `write_unconfirmed`。元数据引擎报告 `WriteUnconfirmed`，
停止后续写入并阻止暂存发布。SET 明确拒绝且句柄已关闭时沿用既有失败策略。需要持久化时，每条
成功写入后执行 open、FLUSH、close。
这三步或写入后的 checkpoint ACL 刷新失败，适配器报告整批失败并保留具体原因。

## 报错

元数据失败的文本由三部分拼成：`TransferFailure` 的标题（阶段、哪一端）+ 具体原因 + 适配器诊断。
- 规划期拒绝：`MetadataPlanError` = 族 + 策略 + `RefusalCause`（源端读不了 / 读失败（带 class）/ 没读 /
  目的端存不了 / 两端编码不同（两个都点名）/ 缺映射器 / 映射失败 / 策略不允许的损失（点名是哪种））。
  `cause().side()` 决定标题里的 Source / Destination。
- 应用期失败：`MetadataApplicationFailure` = 每个失败的族（`failures()`）各自的
  `ApplicationFailureKind`（被拒 / 整批失败 / 会话断 / 取消）+ 存储失败及其诊断，Display 用「; 」逐条列出；
  `family()` / `kind()` / `storage_error()` 指结束应用的那一条（最后一条）。
- Metadata 阶段的 `TransferFailure` 不实现 `source()`：Display 已经完整，链式打印会重复。
- 读源端元数据失败：标题 "observing source metadata failed" + 存储失败及其诊断。

诊断是适配器按契约已脱敏的文本（R8）。服务端拒绝 NFS 的 ACL 读写与 mode / owner / 时间的 SETATTR 时，
诊断带服务端状态名，例如 chown 被拒是 `NFS role failed: NFS4ERR_PERM (permission denied)`；SETATTR 之前的
LOOKUP 失败与 xattr 路径还没有（见 storage-nfs.md「Retry Taxonomy」的缺口）。

## 历史真机证据（2026-09-23，`examples/nfs_metadata_copy.rs`）

下表记录当时的版本与结果；当前自动映射和回退行为以 2026-10-28 的[自动映射验收](../../docs/reports/2026-10-28-auto-acl-validation.md)为准。

入口：`.claude/skills/e2e-nfs/scripts/metadata_matrix.sh`，9 档全过。环境：m1-source（NFSv3，只读源）、
FAS2750 `ontap_lisaauto_nfs`（ONTAP 9.19.1，NFSv4.1）与同机 CIFS share。

| 路径 | 要什么 | 结果 |
|---|---|---|
| 无 NFSACL 扩展的 NFSv3 → NFSv4.1 | 默认 ACL + xattr | 拷贝成功，两族记 `Unsupported`（源端读不了）；Linux nfsd 原生扩展与显式映射见四组合报告 |
| NFSv4.1 → NFSv4.1 | ACL | `Applied`，raw GETACL 回读与源**逐条相等且带标记** |
| NFSv4.1 → NFSv4.1 | 不要 ACL（阴性对照） | 目的端没有标记，校验按预期失败 |
| NFSv4.1 → NFSv4.1 | xattr | 拷贝成功，记 `Unsupported`（该导出没协商到 named attributes） |
| NFSv4.1 → CIFS | ACL | 拷贝成功，记 `Unsupported`（NfsV4 与 Windows SD 编码不同，不做转换） |

（2026-09-23 早先按四档策略跑过一版：`RequireExact` / `AllowKnownLoss` 在上面「做不到」的格子里
都是规划期拒绝。按用户规则改成「要了做不到就跳过」后矩阵 9/9。）

**这台 ONTAP 接受 SETACL**，`RequireExact` 的 ACL 真的落地 —— 不是只看报告：源端先加一条
mode 表达不了的 ACE（`--mark-acl`），再从目的端读回比对。**不加标记的比对没有意义**：
mode 是基线族，两端 ACL 都由同一个 mode 重建，`Omit` 也会「相等」。

**不变式 1（mode 先于 ACL）在这台机器上无法证伪。** 把编译顺序临时对调成 ACL 在前，两种标记
（新增主体 `12345`；给 `EVERYONE@` 加 `WRITE_ACL`）都照样到达。前者符合 ONTAP 的
`v4-acl-preserve`（chmod 保留非 `OWNER@/GROUP@/EVERYONE@` 条目）；后者说明随后的 chmod 没有
重建 `EVERYONE@` —— 最可能是目的端 mode 与 ONTAP 从同一份 ACL 推出的 mode 相同，chmod 是
无变化写入。所以这条不变式的依据仍是 POSIX mask 与不保留 ACL 的服务器，真机上只能证明
「按现顺序不丢」，证明不了「反顺序会丢」。

## 代价

开 ACL/xattr 后源端每个文件多一次 GETACL + LISTXATTR/GETXATTR（NFS 的 `get_acl` 还带
`lookup_fh` 与最多 `MAX_STALE_RETRIES` 次重试），目的端 xattrs 是逐属性串行 `set_xattr`。
海量小文件场景吞吐会明显下降，这也是默认 `Omit` 的原因之一。
