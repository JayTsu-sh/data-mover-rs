# NFS Backend

## 底层依赖

- **crate**：`nfs-rs` 0.11.1，crates.io 正式依赖（同版本亦已发布 PyPI）。原生 NFSACL v3 与 NFSv4 ACL 分别保留各自编码；协议实现由 nfs-rs 独立发布。
- 支持 NFSv3 和 NFSv4 (自动协商 / 升级)。
- 属性缓存用 `moka` (0.12.15)，减少冗余 GETATTR RPC。

## 扫描连接与恢复

NFS 原生连接默认允许短时间恢复明确断连：退避、TCP 重连、会话绑定及安全重发
共用 500 毫秒总预算，最多四次重连，并受原请求的重放许可和时限进一步约束。
耗尽后返回首个类型化断连及请求是否已经发送的证据；无需 URL 策略参数。
`recoverable_traversal` 在 data-mover 中按调用方显式策略提供故障恢复窗口（扫描任务选择 3 秒），
按安全检查点续扫；原生短重试与扫描的生命周期、消费方背压和故障展示分别处理。
详见 [扫描恢复分层](codebase.md#远程扫描)。

目录列举收到原生库的明确断连或 TimedOut 后直接返回，不再经 `NfsRestart::Resend`
追加 250ms / 1s / 2s 退避；该规则同时适用于普通列举与扫描。stale handle、坏 cookie
和明确的服务端繁忙仍按各自的协议恢复规则处理。

`transport_error_kind()` / `is_connection_lost()` 区分明确断连与 TimedOut；
Retry / Remount 只是恢复指导，不会把畸形 RPC / XDR 自动变成 Connectivity。
VerifyThenResume 的修改操作仍是 Protocol / Unknown，重放前需核验。
0.10.x 对 JUKEBOX / DELAY / GRACE 做原生有界退避，耗尽后返回 ServerBusy：
data-mover 保留 Throttled 与原始状态，不再次启动列举退避预算。
原生库增加 v4.2 不表示 data-mover 自动声明该版本；当前 dialect 仍明确映射 v3 / v4.0 / v4.1。

## 普通文件 Direct

普通传输支持既有 `TransferPolicy::Direct`：直接写最终文件，不创建 stage／pointer，
不进行发布 rename。已有文件无截断打开，源数据完整结束后才调整最终长度；空文件同样处理。
源／目标 FH 相同则在写入前拒绝。元数据仍独立复制及校验，失败保留数据。

既有 `NfsStagedProtocol::create_empty_open`／`open_write` 扩展为返回实际句柄与 FH，
适配器复用同一连接的 `NfsSourceProtocol::describe` 核验归属，不增加另一套观察接口。
失败清理只针对本次拥有且受影响的最终文件，路径已替换、已进入元数据阶段或已发布均拒绝删除。
失败／放弃写入后的 CLOSE 最多等待 3 秒；结果未知必须报告，不能宣称目标已清理。
该期限不包括底层 WRITE 的故障检测；目前真实 v4.1 静默丢包检测约 45 秒、连同关闭约 48 秒，
不能据此声称产品已经满足尽早退出目标。普通 Direct 成功也不替代删源前的独立持久化门槛。

真实回归入口及严格验证范围见 [实验室说明](../../tests/lab/README.md#nfs-direct-contract)。

## 已发布普通文件的持久化确认

`Namespace::persist_observed` 使用已核验的目标描述符，只确认普通文件。
身份、大小、mtime／ctime、mode 和 ownership 必须与确认前后重新解析的路径一致；
包括端点前缀和祖先，不能把已被 rename 的缓存目录当作当前路径。
它复用既有 `NfsNamespaceProtocol::stat` 的 fresh 参数，以及 `open_read` 返回的实际 FH；
不创建文件，不修改权限，不读取内容，不创建传输状态。

通过 `NfsStageFile::checkpoint(true)` 发出整文件 COMMIT，再确认 CLOSE 和路径观察。
COMMIT(0,0) 的稳定存储语义见 [RFC 1813 §3.3.21](https://www.rfc-editor.org/rfc/rfc1813.html#section-3.3.21)
及 [RFC 8881 §18.3](https://www.rfc-editor.org/rfc/rfc8881.html#section-18.3)。
CLOSE 也是确认的一部分，nfs-rs 0.11.1 在此收束当前 mount 的 pNFS DS/LAYOUTCOMMIT；
本次没有真实 pNFS DS 设备验收，不能把 Linux 功能用例表述为 pNFS 认证。
原有 `checkpoint(false)` 的回执／verifier 和恢复语义不变。

该操作响应在途取消，关闭最多另等 3 秒。COMMIT 与 CLOSE 均失败时同时保留两者诊断；
确认丢失仍为 Unknown，同时准确保留 Connectivity／Timeout，不授权重放文件或删除源端。
完整内容校验、源端新鲜性、执行身份及最终删除由原有角色与任务层继续负责。
目录及软链接仍明确 Unsupported；OPEN／COMMIT 权限不足也必须失败并保留源端。
该能力不解除产品当前的数据库收尾顺序，也不等于全任务共享故障预算已经接通。

## ACL 能力（2026-10-28）

NFSv3 仅在实际探测到 NFSACL RPC 100227 v3 扩展时声明 `posix_acl`；后端以 typed POSIX
access/default ACL 读写，保留原始条目权限与 mask。NFSv4 根据协商结果声明 `acl`，保留 FATTR4_ACL 有序 ACE。
ACL SET 后完整读回验证；默认 ACL 使用明确的空集合清除，未知/失败观察不会当作空 ACL。
NFSv3 GET 可重放；SET 使用单次传输尝试，传输结果不确定时返回失败，不能声称权限已正确复制。
URL 协议版本本身不构成 ACL 能力证明。当前 ACL 自动复制、损失报告与独立严格比对见
[元数据协商](metadata-negotiation.md#acl-自动复制与错误报告)。四组合的历史实机结果见
[验收报告](../../docs/reports/2026-10-28-nfs-acl-four-way-validation.md)，其旧复制开关不属于当前接口。

## 绑定前缀与目录缓存

连接时绑定配置根，目录缓存以端点身份和绑定的根 FH 隔离。句柄恢复从挂载根重新
查找配置的子目录前缀，确认仍指向原 FH 后才重试。绑定的子目录消失或被替换时，
清除该根作用域的缓存并返回 `Conflict`。fresh 查询使用同一绑定核验当前名字。
Linux v3/v4.1 的旧错误复现及修复后独立核验见
[实验室说明](../../tests/lab/README.md#nfs-bound-root-cache-isolation-2026-11-09)。

NFS 操作的原始 SDK 原因可从 role 错误的 `Error::source` 链获取，其中包含 SDK
已经确认的发送状态、操作结果及恢复动作。展示使用 role 错误的脱敏诊断。

## 元数据应用取消

既有 `Metadata::apply` 的令牌覆盖 NFS 元数据写入及 ACL 读回等待，而不只检查调用前状态。
预先取消返回 Metadata / Cancelled / Transient，不发送修改请求；在途取消返回
Metadata / Cancelled / Unknown，并明确元数据写入未确认。批量 xattr 取消后停止后续修改。
已发送请求可能仍在服务端完成，不能以取消证明属性未变，也不能授权删源。
协议原有安全重放、会话 slot fencing 和正常拒绝分类保持由 backend／nfs-rs 负责。
Linux v3/v4.1 的真实故障范围、取消耗时和未覆盖项见
[实验室说明](../../tests/lab/README.md#nfs-metadata-cancellation-2026-11-09)。

## 读写块大小

挂载后分别计算读写上限：读侧取客户端/默认上限与 rsize 的最小值，写侧取客户端/默认上限与 wsize 的最小值，两者不相互限制。客户端/默认上限继续保持现有 1 MiB 封顶规则，零值视为未指定。
角色接口分别使用读写侧上限。大于写上限的输入 Bytes 块仍零拷贝拆分并进入并发写队列。

## URL 形式

```
nfs://host[:port]/export[/sub/path][?uid=N&gid=N]
```

示例：

```
nfs://nas01/data
nfs://nas01:2049/exports/home?uid=1000&gid=1000
nfs://nas01/exports/home:/prefix?uid=1000&gid=1000
```

`:/prefix` 语法分隔 export 和 mount 后的子路径。

## URL 参数

| 参数 | 默认 | 含义 |
|---|---|---|
| `uid` | 0（URL 没写时 `parse_nfs_url` 补 `uid=0`） | 操作时使用的 Unix uid (RPC AUTH_SYS) |
| `gid` | 0（同上） | 操作时使用的 Unix gid |

NFSv3 服务端启用 `mount_rootonly` 时，MOUNT 要求客户端使用保留源端口。nfs-rs 0.8.6 的
`noresvport` 默认是 `false`；在可绑定保留端口的 root 主机上可显式使用 `version=3&noresvport=false`。
`noresvport=true` 使用临时源端口，即使客户端以 root 运行也会与该服务端策略冲突；NAT 改写源端口也可能导致拒绝。
遇到 `AUTH_TOOWEAK` 或 MOUNT 的 bad-status 解码错误时，应先核对 profile 的该选项、实际运行主机和服务端策略。
2026-10-12 ONTAP 真机仅修正这一客户端选项后完整 NFSv3 runner 通过，无需改服务或代码。

其余查询参数原样转给 nfs-rs，**`readdir-buffer` 除外**：URL 里出现它（参数名按 nfs-rs 的方式百分号解码后比较，
`#` 之后的片段不看）→ `ConfigError`（P7 C7d，用户 2026-09-27 定：只按服务器公布的上限，不接受也不转发，不另设内存上限）。
直接调 `nfs_rs::parse_url_and_mount` 的几个 example / 契约工具不经这里，不受此限。

## 目录回复大小（P7 C7d，nfs-rs 0.8.6）

READDIR / READDIRPLUS 的 `maxcount` 是挂载时服务器公布的读上限（与 READ 同一个：v3 FSINFO `rtmax`，v4.0 `maxread`，
v4.1 `maxread` 再与会话最大回复取小；都不超过 nfs-rs 的 4 MiB 载荷上限），`dircount = maxcount`（只约束名字 / cookie /
fileid，是回复的子集；不用 `dtpref` —— Linux knfsd 那里只报一页）。v4.0 服务器不公布 `maxread` 时仍是 8 KiB。
data-mover 什么都不设。实测（2026-09-27）：ONTAP 9 各版本公布 1 MiB，但目录回复自己封顶在 32 KiB（= v3 `dtpref`）
—— v3 每回复 41 → 175 项、v4.x 23 → 95 项；DXN-2 公布 1 MiB 且照给 —— v3 45 → ~5,600 项、v4.0 39 → 5,000 项，一个回复
约 1 MiB，首页晚到（毫秒级 → 约 0.3 s，冷缓存 v4.0 到数秒）。回复大小 = min(上限, 目录实际内容)，所以小目录不多占内存；
列举同一时刻最多持有一个回复（`read_role_directory` 取完一个才请求下一个），最坏 ≈ 同时在读宽目录的 worker 数 × 回复大小。

## Retry Taxonomy (核心)

NFS 错误必须按 commit `7eb3046` 的分类映射：

| errno | 分类 | 行为 |
|---|---|---|
| `EACCES` | `deny_list` | 不重试，直接返回 `PermissionDenied` |
| `EPERM` | `deny_list` | 不重试，直接返回 `PermissionDenied` |
| `EAGAIN` | `delay_backoff` | 应用层指数退避重试 |
| `ECONNRESET` | `delay_backoff` | 应用层指数退避重试 |
| `ETIMEDOUT` | `delay_backoff` | 同上 |
| `ENOENT` | (映射) | 返回 `FileNotFound` 或 `DirectoryNotFound` |
| `ENOSPC` | (映射) | 返回 `InsufficientSpace` |

**修改 retry 决策必须同步更新本表 + [error-taxonomy.md](error-taxonomy.md)**。

**role 失败的诊断带服务端状态**（`storage/backends/nfs/protocol.rs::classify_error`）：经过
`classify_error` 的失败，服务端回了 NFSv3/v4 状态时，`NfsProtocolFailure.status` 记下 RFC 名字和含义，
诊断是 `NFS role failed: NFS4ERR_BADOWNER (bad owner)` / `NFS session failed: NFS4ERR_BADSESSION (...)`；
nfs-rs 包在 `OperationOutcome` 里的状态也会取出来。传输 / 客户端侧失败没有状态，诊断仍是
`NFS role failed`。分类（class / transience）不受影响。
元数据角色的 SETATTR（mode / owner / 时间）经 `NFSStorage::setattr_retrying` 保留服务端对 SETATTR 的
回答，也走 `classify_error`（分类见 [error-taxonomy.md](error-taxonomy.md)）。
**缺口**：仍走 legacy `StorageError` 再 `classify_role_error` 的路径（SETATTR 之前的 LOOKUP / re-lookup、
xattr、namespace、staged 的多数操作）在转成字符串时丢了 nfs-rs 错误，没有状态。

## 属性与删除

列举通过内联属性向角色提供身份、mode 和 ownership，观察角色按请求补充元数据。
`src/storage/backends/nfs/client/role_delete.rs` 负责 backend 内部的传输 artifact 清理；
公开递归删除由 `storage::delete_tree` 编排，通过 `DeleteTreeItem::EntryFailure` 报告条目失败。

## Mount 保活

- NFS 需要 mount handle 持续活着，不能断开重连随便用。
- `NFSStorage` 内部持有 mount，drop 时自动 unmount。
- 长时空闲的 mount 可能被服务器踢，需要 keepalive。

## moka 缓存

- 缓存 NFS attr (mode/mtime/size 等) 减少 GETATTR。
- TTL 在 NFSStorage 构造时配置。
- **改 attr 后必须 invalidate**，否则下次 GETATTR 会读到 stale。

## 公开导出

- `storage::connect_backend(BackendConfig::Nfs(..))` 构造角色连接。
- `storage::list_exports` 提供 export 发现；具体客户端留在 backend 内部。
- `ensure_dir = true` 时补齐缺失的根路径；网络和权限错误如实报告。

## 已知陷阱

| 陷阱 | 应对 |
|---|---|
| EACCES 被当成可重试 | 已修，必须 deny_list |
| GETATTR 读到 stale | 改 attr 后调用 invalidate |
| mount 被踢 | 长 session 加 keepalive |
| uid/gid 默认 1000 不匹配服务器 | URL 参数显式指定 |
| v3 vs v4 差异 (例如 `setattr` 字段) | 走 `nfs-rs` 的协议无关接口 |

### NFSv4 owner / owner_group 是字符串，nfs-rs 会把认不出的名字变成 65534

NFSv3 的 uid/gid 是数字；NFSv4.0/4.1 线上是 UTF-8 字符串（`owner` / `owner_group`）。ONTAP 在 SVM
能把 id 映射成名字时发 `name@domain`，否则发数字串 —— FAS2750 实测：uid 0 → `root@localdomain`，
1000 / 4242 / 65533（SVM 无对应用户）→ `"1000"` 等，v4.0 与 v4.1 一致。nfs-rs 0.8.4
`parse_numeric_owner` 只认数字串、`N@domain` 与 `root`，其余名字**不报错地**给 65534。接了
LDAP/NIS 的 SVM 会让普通用户都走名字形式，拷过去就全是 nobody。

我们这边的处理（`src/storage/backends/nfs/client/owner.rs` `owner_id`，用在角色 stat 与列举属性）：按**协商到的版本**
判断 —— v3 的数值原样可信；v4 只有非空的数字串、`N@domain`、`root` / `root@…` 才信 nfs-rs 的数值，
其余（包括服务端没发这个 RECOMMENDED 属性时 nfs-rs 留下的空串 + 0）给 `None`。之后：
- 拷贝走 `observe_copy_bound` 的「只有 mode」路径：mode 照拷，owner/group 记为损失
  `OwnerAndGroupUnmapped`（与 HDFS 那种「源端本来就没有数字 owner」的 `OwnerAndGroupDropped` 分开），
  文件不失败（用户规则：做不到的跳过并记原因）。目的端文件的 owner/group 于是是**执行拷贝的那个身份**
  （以 root 跑就是 root:root 建出来的，只是不再 chown）。只有一半（仅 group 或仅 owner）映射不了时
  两个都丢 —— 模型里没有只改一半的 mutation，列为后续。
- 其余观测：`InlineOnly` / `BestEffort` 下 ownership 为 `MetadataObservation::Unsupported`，不再
  `unwrap_or_default()` 成 0（root）；`Required` 下整条观测以 `FailureClass::Unsupported` 失败（拷贝路径
  不走这里，它走上面的 `observe_copy_bound`）。
- **set-id 位跟着 owner 走**（`model::without_unowned_set_id`）：owner 不带过去时文件归执行拷贝的身份所有，
  以 root 跑就是 root，所以 uid 未知去掉 setuid，gid 未知且不是目录去掉 setgid（目录的 setgid 只是
  让子项继承组，不授予权限）。拷贝路径（只拷文件，也覆盖 HDFS 的 mode-only）、legacy `NASEntry`
  （所有 legacy 消费方都会应用这个 mode 且不 chown）与 tar 头三处用同一条规则。
- tar 打包（`src/tar_pack.rs` `header_ownership`）：缺的 uid/gid 记为 65534，并去掉 setuid/setgid 位
  —— 以前 `unwrap_or(0)` 会把它写成 root。
- legacy 路径收到 `None` 的行为有三种，均不会写成 0（mode 已按上一条去掉 set-id 位）：Local 与 NFS 的 `write_file` / `create_file`
  两个都不 chown；NFS 的 `set_entry_metadata` 与 `create_symlink` 分别传 uid、gid，只设已知的那个。
- **目的端的镜像问题**（未处理，列为后续）：nfs-rs `encode_setattr` 总是发数字串；ONTAP 关掉
  `-v4-numeric-ids` 或用 Kerberos 时会回 `NFS4ERR_BADOWNER`，我们现在把它归成 Protocol + Unknown，
  报错不够精确，且需要真机验证。

上游：nfs-rs 0.8.4 `src/nfs4/attrs.rs:654`（`parse_numeric_owner`）应暴露「映射不了」而不是伪造 nobody。

## 传输 artifact 与列举 (ADR-0006 C3b)

- role namespace `List` 隐藏 `.data-mover-*`（相对根的任一段，先于过滤
  与 GETATTR）；role namespace 拒绝寻址它们。
- role `List` 自 P7 C7 起**逐页流式**（`storage/backends/nfs/listing.rs` 的生产者 + `src/storage/backends/nfs/client/role_listing.rs` 的
  READDIRPLUS 读取）：nfs-rs 的 `readdirplus` 流逐条取，按 `page_hint` 攒页交出，一次最多多读一个回复；
  消费方 drop 或取消 → 下一条之前停，**不放弃在途的 READDIRPLUS**（NFSv4.1 被取消的请求会把 session slot 围起来）。
  - **下钻提示**：每个子目录带一份**拷贝**出来的文件句柄（`DescentHint`，从不引用回复缓冲），遍历下钻时带回来，
    子目录直接用它发 READDIRPLUS，不再每目录 LOOKUP。没有提示（遍历根、`delete_tree` 这类不带提示的
    调用方）或提示失效（`STALE` / `BADHANDLE` / `FHEXPIRED`）才按路径 `lookup_fh`（它照旧读写 `GLOBAL_CACHE`）。
  - **列举不再写 `GLOBAL_CACHE`**：C7 之前每列一个目录就把所有子目录句柄写进去，m1-source 整树上缓存常驻约
    13.5 万项 / 92 MB、另有过期碎片约 99 MB（P7 §12.7 内存根因）。变更路径（`create_dir_all`、`lookup_fh`、
    rmdir / rename 的失效）照旧用它。
  - **重试分类**：句柄失效 → 解析路径（提示失效时一次，之后忘掉缓存再解析
    至多 3 次）；`DELAY` / `JUKEBOX` / `GRACE` 的原生 ServerBusy 耗尽结果保持 Throttled，
    不再启动外层退避；明确断连立即结束本次列举，让扫描恢复窗口处理。其他获准 Resend 的失败
    仍按既有 250 ms / 1 s / 2 s 预算处理，不能仅凭“可安全重发”认定连接健康。
    错误直接经 `classify_error`，保留服务端状态名。
  - **首页前后都按 cookie 续读（P7 C7c，`c0ff649` 补齐首页前；nfs-rs 0.8.5 `Mount::readdirplus_page`）**：读者一页一页地从列举持有的
    `DirectoryCookie`（cookie + verifier）读，整个回复取完且目录未完才把 `next` 报给列举（`reached`）。失败按上面
    分类 / 预算重试，保留已攒的页，从最后一个完整取完的回复之后续读；句柄解析后变了则从目录开头读（cookie 在别的句柄上无意义），
    仍保留已攒的页与去重记录。
    - 去重：列举记住已取子项 `(fileid, 名字)` 的带密钥 64 位摘要（`listing_resume.rs`），读者看每一项之前先问
      `first_sight`（在 `.snapshot` 的 LOOKUP 之前），已取的跳过；只有 push / hide 之后才算取过（看到一半读取失败的那项续读后
      还会再看）。不用名字本身：nfs-rs 把非 UTF-8 名字有损解码，两个不同名字可能成同一串。上限 2^18 项（每列举约 4.5 MiB）；
      超过就永久停止记录，首页后的失败照 C7 结局（`Interrupted`）；尚未交出首页时，获准重试后可丢掉本次未发布缓冲、
      从目录开头重读，但不重新开启去重或补满预算，因此反复重放同一批隐藏项也有界。
    - cookie 循环：同一次读取里 `next` 重复 → `NfsReadEnd::Repeated` → 该列举 `Protocol` / Permanent（先交出已读到的）。
      只在一次读取内判：不认 cookie、续读时从头重发整个目录的服务器（去重吸收）能读完。nfs-rs 自己拒绝“不前进的页”（`Xdr`，
      `Protocol` / Unknown）。
    - cookie 被拒（`is_bad_directory_cookie`：`NFS3ERR_BAD_COOKIE` / `NFS4ERR_BAD_COOKIE` / `NFS4ERR_NOT_SAME`，
      `NfsRestart::FromStart`），或续读的 cookie 被答以空的目录末尾（ONTAP 与 DXN-2 答不认识的 cookie 就是这样；目录真在
      回复边界结束时也会这样，代价是多读一遍）→ 从目录开头读、跳过已取的，至多 3 次。
    - 真机事实（nfs-rs 0.8.5 CHANGELOG）：ONTAP（v3 / v4.0 / v4.1）拒绝乱写的 verifier（`BAD_COOKIE`）；DXN-2（v3 / v4.0）
      接受乱写的 cookie 与 verifier —— 目录在两次读取之间变了时，续读可能静默漏掉或重复（重复由去重吸收；漏掉的属于
      P7 Q12“变化中的目录”）。
    - 去重记录完整时，每接收新子项（push / hide，包括子项失败与隐藏项），首页前后都续满重试预算；重放旧项、只看到尚未接收的项
      都不补预算。节流只重置退避加倍，总时长预算仍是该列举的。重试用尽后已读到的先交出，遍历记 `Interrupted`（没有子项则
      `Unreadable`）；可安全重发的传输失败在已有页交出时只让该列举失败，尚未交出首页时仍保留会话作用域。
      每次保留进度的续读打一条 `info!`（相对路径、原因、已交出页数）。
    - 真机（C7c）：ONTAP v3 / v4.0 / v4.1、DXN-2 v3 / v4.0 上 5 万文件目录与 base 逐行相同；`ss -K` 掐断连接时只有 v4.1 把
      `Retry` 交给列举（续读），v3 / v4.0 由 nfs-rs 自己重连重发；注入式故障（首页后截断回复再报 `ConnectionReset`）下五种都
      读完、0 重复。见 P7 设计 §14 C7c。
- role `List`（`drain_readdirplus` → `complete_v3_child` → `listed_child`）在描述 NFSv3 子项前补齐协议允许省略的核心属性与句柄：
  - 两者齐全 → 直接描述，不增加 RPC；有句柄、缺属性 → GETATTR 该子项句柄；缺句柄 → 用**本次 READDIRPLUS 的目录句柄**
    LOOKUP 子项名字，回复仍缺属性则 GETATTR 返回的句柄。不得从 export 根重新解析子项 basename（MR !58）。
  - LOOKUP 可能观察到被替换的对象，必须使用这次查询对应的句柄和属性，不能沿用旧列举项属性。
  - 补齐是形成核心条目所需的 I/O，不是可选 metadata family 的额外观察；保持逐项、背压有界，每个子项开始前检查取消，
    已开始的补齐允许完成。重放项、隐藏 artifact、不可信名字不补查。列举不写全局句柄缓存。
  - NOENT、ACCES、子项 stale 等保留具体状态和子项失败分类，兄弟照常；连接、节流及 LOOKUP 使用的父目录句柄失效
    交给已有列举恢复预算处理。NFSv4 缺属性/句柄的原有失败语义不变。
  - 2026-10-26 抓包确认 `10.128.133.31:/nfs/lisa_long_nfs` 根目录的 `mig_hsxl` / `ccma` 同时返回
    `attributes_follow=0`、`handle_follow=0`，READDIRPLUS 状态为 `NFS3_OK`；nfs-rs 0.8.6 保留该信息，补齐由本项目承担。
- **ONTAP 的 `.snapshot`（P7 C7b，用户 2026-09-26 定，`role_listing.rs` 的 `snapshot_directory`）**：ONTAP 9.19.1 的
  NFSv3 READDIRPLUS 在卷根列出 `.snapshot`，**带句柄、不带属性**；NFSv4 READDIR 不列它。真机实测：它与卷根 **fsid 相同**
  （只有其中每个快照的 fsid 不同，v3 `0x<n>80231f3a`），从任何目录 LOOKUP 都是同一个对象（fileid = 卷根 + 3，mode 0777，
  nlink = 2 + 快照数），名字被保留（任何目录里 MKDIR `.snapshot` 回 `EXIST`）；快照里的子项 v3 READDIRPLUS 也不带属性。
  规则（**只限 NFSv3**，只看名字恰为 `.snapshot` 且 `post_op_attr` 缺失的项）：
  - 在被列目录里 LOOKUP `.snapshot` 一次（回复没带属性再对返回的句柄 GETATTR）；
  - 是目录 → **隐藏**：不列出、不算失败、不下钻；计入页的 `internal_hidden`（与 `.data-mover-*` 同一计数，不在 `listed`
    里，`listed == emitted + filtered + failed + vanished` 照旧成立），并打一条 `info!`（只含导出内的相对路径）；
  - 不是目录 → 用查到的属性与句柄（拷贝）当普通子项；
  - 查失败 → 该子项失败，分类与状态取自 LOOKUP / GETATTR（`NOENT` 即 `NotFound` = 消失）；会话（`Connectivity`）、
    服务端忙（`Throttled`）、LOOKUP 用的目录句柄失效（`STALE` / `BADHANDLE`）则按 READDIRPLUS 失败结束
    这次读取（首页前从头重读 / 退避 / 重发，首页后 `Interrupted`）。
  - 带属性的 `.snapshot`（例如 DXN 上真建的目录）及其他名字按普通子项处理：缺失核心字段时补齐，但不因为补查后是目录
    而隐藏。NFSv4 一律照旧。
  - 结果：ONTAP 同一导出 v3 与 v4.x 列出同样的条目、零失败；每次列卷根多一次 LOOKUP（和一条 `info!`）。
  - **残余风险**：某台服务器对一个**真实的**、名叫 `.snapshot` 的目录也不给属性（NFSv3 允许任何项省略；例如 Linux knfsd
    对拼不出句柄的挂载点），它会被隐藏、不迁移 —— 只留 `info!` 与 `internal_hidden` 计数。ONTAP 上不会发生（名字保留），
    DXN 给真目录带属性。
  - `delete_tree`：卷根列举不再带一个 `.snapshot` 子项失败，所以对**非 backend 根**的 junction 卷根 `delete_root` 会发出
    RMDIR，由 ONTAP 拒绝（之前因子项失败不发）。RMDIR 不递归，不会删掉什么。
- READDIR 与 GETATTR 在请求时间元数据时要求 mtime。缺失时即使有 atime 或 ctime，
  也返回永久 `Protocol` 观测失败，防止清单比较将未知 mtime 当成真实的 Unix 纪元零值。
  `InlineOnly` 和 `BestEffort` 同时保留现有的 atime 和 ctime 供过滤使用，遍历仍报告
  缺 mtime 的失败。`Required` 缺 mtime 时整族失败。缺失的 atime 按过滤规则处理。
  未请求时间时仍返回 `NotRequested`。
  ctime 只提供变更证据。直接写和绑定批次均在写入前拒绝 `changed` 或 `created`。
  绑定批次预检返回首项非法时间的索引且已写条数为零。删源改写测试只恢复 mtime，
  保留原观察的 ctime，核对等长改写后旧观察触发冲突且源文件仍在。
  拷贝计划、持久化和删源各自校验必需的时间字段。
  普通传输或 Expert 可发现目标进度时，`Checkpointed` 要求文件句柄之外的内容版本。
  NFS 仅在 mtime 和 ctime 齐备时提供该版本。只有 mtime 时仍能过滤和显式
  `AtomicReplace`。自动元数据观察失败时保留该错误。观察成功但稳定句柄的两次 mtime
  或 ctime 相互矛盾时返回 `Conflict`，缺少恢复版本时在目标准备前返回源端永久
  `Unsupported`，保留已有断点和最终文件。
- role `List` 的描述符带 `inline_timestamps` + `inline_ownership`（P7 C0）：同一份 READDIRPLUS 属性，owner / group
  经同一个 `owner_id` 映射（映射不了 → `Unmapped`，与 GETATTR 路径一样报 `Unsupported`，`Required` 时同样拒绝）。
  v4 READDIR 与 GETATTR 请求同一个 `standard_getattr_bitmap`，v3 READDIRPLUS 带完整 fattr3，所以
  `NfsMetadataAdapter::observe_listed` 对只要 ownership / timestamps（ACL / xattr 为 Omit / InlineOnly 或 mount
  不支持）的计划直接用列举属性作答，遍历不再每条目一次 GETATTR；两条路径共用 `observations()`，
  `metadata_tests.rs::a_listed_child_is_observed_exactly_as_a_getattr_would` 逐计划比对。
- `delete_dir_all(_with_progress)` 使用专用原始删除模块，包含传输 artifact，并传播列举/删除错误。

## Namespace 角色的建目录（`src/storage/backends/nfs/client/role_namespace.rs`，2026-09-27）

- `Namespace::create_directory` **只建一层**（与 CIFS / HDFS 一致；trait 契约允许已存在的目录答成功，挡路的非目录被
  删掉重建则是 NFS 独有的迁移语义，见下）；递归由 backend 无关的
  `storage::create_directory_all` 逐层驱动，所以它"被拒但已是目录的层算已存在"的规则也管到 NFS 的中间层。
  此前它转发给 legacy 递归 `NFSStorage::create_dir_all`，中间层在一次调用里建完，规则够不到；legacy 调用方
  （`StorageEnum`、legacy `create_file` / `rename`）仍用 legacy 递归版，**行为不变**。
- **role 写路径建父目录**（`src/storage/backends/nfs/client/role_create.rs`，2026-09-27）：staged 的 `create_empty_open`（独占 CREATE，
  stage / 指针临时名）与 `Staged` / `Namespace` 的 `rename` 先 `role_create_all(父目录)`：从句柄缓存里最深的一层往下
  逐层调一层 MKDIR，被拒（条目 `PermissionDenied`）的层 LOOKUP 一次，是目录则继续，探测 `Cancelled` / `Connectivity` /
  `Authentication` / `Throttled` 报探测的失败，否则报原来的拒绝 —— 与 `storage::create_directory_all` 同一规则。
  整条父路径都在缓存里 → 零 RPC。独占 CREATE 的回答直接 `classify_error`（`ACCES` / `ROFS` → `PermissionDenied` /
  Permanent，保留状态名）；`STALE` → 忘掉缓存再解析父目录，父目录已被外部删掉（`NotFound`）→ 同一次调用里
  `role_create_all` 重建一次再 CREATE。rename 本身（`src/storage/backends/nfs/client/role_rename.rs`，NFS 收尾）按 role 解析两个父目录
  （`role_lookup_fh`）后发 RENAME，回答直接 `classify_error`：`ACCES` / `PERM` / `ROFS` → `PermissionDenied` / Permanent，
  `XDEV` → `Unsupported`，`NOTEMPTY` / `EXIST` / `ISDIR` / `NOTDIR` → `Conflict`（此前经 legacy 字符串包装一律 `Protocol` /
  Unknown，可重试）；`STALE` / `BADHANDLE` / `NOENT` 忘掉缓存重试至多 3 次；成功后忘掉两边名字以下的句柄缓存。
- **建父目录的失败报在失败的那一层**（NFS 收尾）：`role_create_all` 里某层失败（被拒、探测失败、其他类别），
  `NfsProtocolFailure::at_level` 记下那一层，`role_failure` / `entry_scoped` 把条目失败的路径改成那一层，操作不变，诊断写
  为哪个条目建（``creating a missing parent directory of `<条目>` (<操作>): <状态>``；`Namespace::rename` 写目的路径）。
  嵌套（一层 MKDIR 里重建消失的已缓存父目录）保留嵌套调用报出的那层（更靠上的祖先）；与该层无关的失败（`Cancelled` /
  `Connectivity` / `Authentication` / `Throttled`）不打层；层路径是规范化的拼法（写 `d//a/f` 时父目录层报成 `d/a`）；目的端 prepare 的
  `transient_collision` 不把它当撞名。此前一律报在要写 / 改名的条目上。
- 一层：句柄缓存里已有该目录 → 成功、零 RPC（与 legacy 最深缓存层一样；外部删掉了缓存过的目录时，下一层 MKDIR
  会 `STALE` → 忘掉缓存再解析父目录 → `NotFound` → **同一次调用里重建父目录一次**（`role_create_all`，逐层）再建
  这一层，于是一次 `create_directory_all` 就把路径重建出来，与 legacy 一样；重建后仍不存在 → `NotFound` / Transient。
  一开始就解析不到的父目录照旧 `NotFound` / Permanent，不重建）。这是 `Namespace::create_directory`“只建一层”的
  NFS 例外，已写进 trait 文档（`src/storage/roles/namespace.rs`）：那时一次调用可能建不止一层。
  否则 LOOKUP 父目录（经缓存；`role_lookup_fh` 按 role 分类：`ACCES` / `PERM` / `ROFS` → `PermissionDenied`，`NOENT` →
  `NotFound`，断连 → `Connectivity`，保留状态名）后 MKDIR：
  - `EXIST` → LOOKUP 该名字（无属性则 GETATTR）：目录 → 成功；**非目录（文件 / 符号链接）→ 删掉再 MKDIR**
    —— legacy 的 rsync 式迁移语义，保留，`warn!` 记录；REMOVE 的 `NOENT` 当作兄弟任务已删，`ISDIR` / `NOTEMPTY` 当作兄弟任务已删并建好了目录（再 MKDIR → `EXIST` → 目录）。
  - `STALE` / `BADHANDLE` / `NOENT`（并发改名 / 删除）→ 核验原根绑定、忘掉路径缓存、重试。
  - 其余直接 `classify_error`（保留状态名）：`ACCES` / `PERM` / `ROFS` → 条目 `PermissionDenied` / Permanent。
  - 至多 `MAX_STALE_RETRIES`（3）次重试，用尽报最后的原因（一直被非目录挡住 → `Conflict` / Unknown，最后那个
    非目录不删 —— 没有重试可用来建目录时不做破坏性的一步）。
  - 残余：v3 MKDIR 回复可以不带句柄（ONTAP / DXN 都带），nfs-rs 此时报 `Rpc` → 会话失败。
- 真机（`tests/nfs_mkdir_contract.rs`，e2e-nfs 步骤 4b）：uid 4242 在 `dm-mkdir-*/ro`（0555）下的 `ro/w`（0777）里
  `create_directory_all("…/ro/w/new")` 成功，`"…/ro/new"` → `PermissionDenied` / Permanent 报在 `…/ro/new`。
  已存在目录、父目录不可写时：**DXN-2 v3 / v4.0 回 `ACCES`**（先查权限；旧代码在这里整条失败，报在第一层、
  `Protocol` / Unknown），**ONTAP v3 / v4.0 / v4.1 回 `EXIST`**（先查重名；旧代码能过已存在的层，但新层被拒是
  `Protocol` / Unknown）。ONTAP 的 `.snapshot`（任何目录都能到，只读）：MKDIR `.snapshot` 本身回 `EXIST`，
  其下新建回 `NFS3ERR_ROFS` / `NFS4ERR_ROFS` → `PermissionDenied`。没有真正的只读导出（不新建导出）。
  2026-09-27 起还验：以 uid 4242 写 `…/ro/missing/sub/f`（staged prepare，父目录缺失且落在不可写的 `ro` 下）→
  `PermissionDenied` / Permanent（旧代码 `Protocol` / Unknown）；本身份建过（已缓存）、再由 URL 身份删掉的目录，一次
  `create_directory_all` 其下路径即重建（旧代码 `NotFound` / Transient），往其中写文件也成功（旧代码同样成功：discovery
  的 LOOKUP 先清掉了过期缓存）。ONTAP v3 / v4.0 / v4.1、DXN-2 v3 / v4.0 全过。

## 创建权限

新建目录使用 `0755`。源端没有可用 mode 时，新建数据文件从 CREATE 起使用 `0644`。
若可信的已编译元数据计划稍后会应用源 mode，数据 stage 先以 `0600` 创建，避免传输期间暴露私有源数据，
随后由既有元数据应用阶段设置源权限。此判定不使用仅供展示的 `inline_mode`。
检查点及其临时文件维持 `0600`，包括可能携带原始源片段的 v2 检查点。

## 目的端恢复（ADR-0006 C10，`src/storage/backends/nfs/at_destination.rs`）

续传状态全在最终文件旁，运行 data-mover 的机器上什么都不存（C21 起所有后端都如此，本地恢复存储已删除）。
- 名字只由最终文件名决定：`.data-mover-<d>.stage` / `.pointer`（+ 固定 `.pointer.tmp`）。**没有 claim 文件**：
  NFS 没有所有主机都遵守的锁。
- 指针 = `DMDPTR01{binding, 传输标识, 持久前缀, "DMNSTG01" ‖ 16 字节 nonce}`，只在句柄 `checkpoint()`（COMMIT /
  FILE_SYNC）证明前缀之后写；写法：删临时名 → 独占创建 → `write_at`（nfs-rs 返回前已 COMMIT）→ close → rename 覆盖。
  rename 回复丢失 → 读回比较字节。
- **nonce 围栏**：每次 prepare 取新 nonce；续传先用自己的 nonce 重写指针（接管）再截断 stage；之后每次重写指针、
  发布 rename 前、清理前都读回指针，nonce 不同（或写过后指针没了）→ `Conflict`（永久），不碰那些名字。围栏是检查
  不是锁；非 recoverable 的 stage 在第一个检查点之前没有指针可比 —— 都靠调用方契约兜底，读回校验抓混写的字节。
- 旧路径已在 C10d 删除：随机名 stage、`<stage>.checkpoint`（`DMNCKP01`）、`DMNRCV03` 恢复身份与 `.claim-` 改名
  恢复；store 时代的 `StagedDestination::prepare` / `recovery_identity` / `recover` / `prepare_ephemeral` /
  `handoff_recovery` 已在 C21 从 trait 删除。stage 只能经 `prepare_at_destination` 准备，`validate`
  只接受 at_destination 的确定名 stage。单测在 `staged_tests.rs` 用 `prepare_stage` / `prepare_ephemeral_stage` /
  `resume_stage` 辅助函数（Restart / 非 recoverable / Discover）。
- 续传遇 `PermissionDenied`（元数据已施加）→ 经元数据角色设回 0600 再打开。
- `rmdir` / `rename` 成功后 `GLOBAL_CACHE` 会忘掉该路径及其下所有目录句柄（C10a），否则改名后重建的目录会被
  解析到旧目录里。
- 真机：`tests/lab/tools/nfs3_contract.rs --dialect nfs41`（`validate_recovery` 覆盖续传与接管），`resume_matrix.sh`
  `DEST=nfs://…`。ONTAP NFSv4.1 已验（2026-09-25）；NFSv3 真机待定（WSL 下 ONTAP v3 MOUNT 被拒，m1-target 的 v3
  导出路径未知）。

## 测试

- `tests/lab/tools/storage_role_operations/` — `--backend nfs traverse` 遍历 export。
- `examples/nfs_export.rs` — 查询 export 元信息。
- `tests/lab/tools/nfs_opt_dir.rs` — 创建优化目录结构。
- `tests/nfs_mkdir_contract.rs`（`#[ignore]`，`NFS_REAL_URL`）— 不可写的已存在层上 `create_directory_all`、
  父目录缺失且被拒的写、外部删掉的已缓存目录一次重建，可选 `NFS_REAL_RO_PATH` 只读文件系统。
- skill：`.claude/skills/e2e-nfs/` (需要 `.env`)。

## 改 NFS 时

1. 读本 doc + [error-taxonomy.md](error-taxonomy.md) 的 NFS 段。
2. 改 retry 决策必须更新两个 doc 的映射表。
3. 调 `backend-specialist` agent 传 `nfs`。
4. 改完跑 `make e2e-nfs` (需测试服务器)。

目录列举的路径句柄解析使用 `role_lookup_fh`，保留原生 LOOKUP 的 Connectivity/Timeout 分类。旧 `lookup_fh` 会把原生错误转成字符串，不能用于扫描角色，否则恢复期间并发目录失败会被误报成 Protocol/Unknown。

### 根目录观察与持久性

现有 Namespace::stat 接受空 StoragePath 所表示的绑定根；persist_observed 仅对根目录放开路径准入，并保留当前身份、ctime／mtime、属性和前后 fresh 前缀复核。根文件、根删除和根创建仍被拒绝，不新增公开函数或类型。真实 v3／v4.1 根元数据回归覆盖 mode 的闪断、持续断连、静默超时、取消、丢确认，以及 owner／time 取消和 v4.1 ACL 写入／读回取消，共 16 例。显式恢复后由服务端独立核验子文件及请求属性，取消返回小于 1 秒；未据此声称整个迁移已有统一 3 秒预算。

## 已有软链接的绑定写入

NFSv3、v4.0 和 v4.1 通过现有 `Metadata::apply_bound_entry` 支持目录与软链接。
写入前从绑定根重新查找名称，核验类型和 FH 身份。软链接只允许时间与数字属主、属组，
`NumericOwnership` 携带的 mode 不发送，单独的 mode、ACL、xattr 和创建时间均拒绝。
所有修改使用同一个 FH，失效时不按名称重新绑定。权限、身份映射及时间精度受服务端约束。
在途取消或结果未知会保留已确认前缀并标记 `write_unconfirmed`，调用方须复核原名、原值和属性。
独占测试导出可用 `LAB_NFS_DIRECT_URL` 运行 `nfs_mkdir_contract` 中的
`real_nfs_bound_symlink_preserves_referent_and_refuses_replacement`，需要数字 chown 权限。
