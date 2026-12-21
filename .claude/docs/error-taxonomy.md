# Error Taxonomy

## `StorageError` 29 个变体 (src/error.rs)

| # | 变体 | 含义 / 来源 |
|---|---|---|
| 1 | `IoError(std::io::Error)` | std::io / tokio::io 错误透传 |
| 2 | `ConfigError(String)` | 配置非法 (URL 字段缺失等) |
| 3 | `UnsupportedType(String)` | 不支持的存储类型 |
| 4 | `OperationError(String)` | 通用操作错误 (尽量避免，应映射到具体变体) |
| 5 | `InvalidPath(String)` | 路径格式非法 |
| 6 | `InvalidFilterExpression(String)` | filter DSL 表达式语法错 |
| 7 | `MismatchedParentheses(String)` | filter DSL 括号不匹配 |
| 8 | `InvalidToken(String)` | filter DSL 非法 token |
| 9 | `UnexpectedEndOfToken(String)` | filter DSL 表达式提前结束 |
| 10 | `ChecksumError(String)` | blake3 校验失败 |
| 11 | `Cancelled` | **不是错误**，是 CancellationToken 信号 |
| 12 | `S3Error(String)` | S3 SDK 错误 (除已映射的 404 等) |
| 13 | `NfsError(String)` | NFS 协议错误 (除已映射的 EACCES 等) |
| 14 | `FileNotFound(String)` | S3 404 / NFS ENOENT (file) / Local |
| 15 | `DirectoryNotFound(String)` | NFS ENOENT (dir) / S3 NoSuchBucket |
| 16 | `PermissionDenied(String)` | NFS EACCES/EPERM / Win ACL deny |
| 17 | `MismatchedType` | StorageEnum 与 file handle type 不匹配 |
| 18 | `TaskJoinError(String)` | tokio JoinError 透传 |
| 19 | `UrlParseError(String)` | URL 解析失败 (统一入口) |
| 20 | `SerializationError(String)` | serde / binrw 错误 |
| 21 | `InsufficientSpace(String)` | NFS ENOSPC / S3 quota |
| 22 | `FileLockError(String)` | 文件锁冲突 |
| 23 | `WinAceError(String)` | Windows ACL/SDDL 错误 |
| 24 | `CifsError(String)` | SMB/CIFS 协议错误 (除已映射的) |
| 25 | `HdfsOperation(HdfsOperationError)` | HDFS 结构化操作错误 (带 operation / kind / retryable) |
| 26 | `ReadError(String)` | 从源存储读取文件数据失败 |
| 27 | `WriteError(String)` | 向目标存储写入文件数据失败 |
| 28 | `MismatchData(Vec<MismatchDataField>)` | 完整性比对：文件内容或条目类型不匹配 |
| 29 | `MismatchMeta(Vec<MismatchMetaField>)` | 完整性比对：POSIX 元数据不匹配 |

> 表格顺序跟 `src/error.rs` 的声明顺序一致；`HdfsOperation` 在源文件里排第一，这里按补录时间
> 放在末尾。2026-09-17 复核：`grep -c '#\[error' src/error.rs` = 29，此前表与 R3 的 verify
> 命令都停在 24，25-29 是期间新增但没同步进来的。

## Remote scan network categories (2026-11-02)

Role-based adapters distinguish `FailureClass::Timeout` from definite `Connectivity`.
NFS recovery wrappers retain transport timeouts while replay-sensitive uncertain mutations
remain `Protocol` / `Unknown`. SMB uses `Error::network_failure()` and retains unknown
mutation outcomes. S3 SDK/body typed timeout causes remain `Timeout`, including errors
after response headers; truncated bodies are `Connectivity`. Complete malformed XML
and HTTP 5xx are protocol failures, with transient 5xx retried only where the operation permits safe service retries.
All operations share `connect_backend`; backends do not branch on whether a caller is scanning.
`traversal::recoverable_traversal` owns the caller-selected recovery window after the first
detected fault; `ScanFailureSignal` supplies independent operation deadlines. Ordinary listing
and traversal do not enable recovery implicitly. Applications select budgets (such as three
seconds for scans) and own task status and presentation. Transport failures surface after the
client's bounded recovery rather than starting another backend network backoff. Non-scan retries are decided per operation:
stateless page/service retries and invalid-handle recovery differ from replay-sensitive writes.
HDFS separates explicit `Connectivity` and `Timeout` from other I/O and unknown RPC errors;
unknown server exceptions are `Protocol`, not evidence of a lost connection.

## Retry Taxonomy (commit `7eb3046`)

调用方 (例如 sync 引擎) 根据 `StorageError` 决定是否重试：

| 错误 | 决策 | 备注 |
|---|---|---|
| `Cancelled` | **不是错误** | 上游可重入队，不算失败 |
| `IoError` | 视具体 io kind 决定 | tokio io 错误 kind 看具体 |
| `S3Error` | delay_backoff (除非 4xx) | 5xx / 网络错误重试 |
| `NfsError(EACCES/EPERM)` | **deny_list** | 直接失败，不重试 |
| `NfsError(EAGAIN/ECONNRESET)` | **delay_backoff** | 指数退避 |
| `CifsError` | 视具体 NTSTATUS 决定 | 大多 deny_list |
| `FileNotFound` | deny_list | 不重试 |
| `DirectoryNotFound` | deny_list | 不重试 |
| `PermissionDenied` | deny_list | 不重试 |
| `ChecksumError` | retry once 然后 deny_list | 第一次可能传输错，第二次大概率源已损坏 |
| `InsufficientSpace` | deny_list | 不重试 |
| `TaskJoinError` | deny_list | 内部 panic，重试无意义 |
| `UrlParseError` | deny_list | 配置问题 |
| 其他 | deny_list (默认保守) | 修改默认决策需要 PR 说明 |

## 映射规则

### S3

| 来源 | 映射到 |
|---|---|
| `NoSuchKey` | `FileNotFound(key)` |
| `NoSuchBucket` | `DirectoryNotFound(bucket)` |
| 其他 GetObject 错误 | `S3Error(...)` |
| HeadObject 404 | `FileNotFound(key)` |
| 网络错误 | `S3Error(...)` (走 delay_backoff) |
| `s3+https://` 连接时证书校验失败（自签 / 私有 CA / 过期 / 主机名不符） | `ConfigError(...)`，报错写明 `SSL_CERT_FILE` / `tls_verify=false`；重试改变不了证书 |

role-based S3（`crates/backend-s3/src/backend/client/role_protocol.rs` → `FailureClass`，ADR-0006 C6）

`CompleteMultipartUpload` 的 HTTP 200 内嵌服务错误优先于下表通用映射。SDK 解析出的错误即使没有 Code 也不能通过核对旧目标改报成功。保留认证的会话错误和明确拒绝的原类别。内嵌 `NoSuchUpload`、`NoSuchKey`、`NoSuchVersion` 报条目 `Protocol` / Unknown。内嵌节流和请求超时分别报条目 `Throttled` / Transient 和 `Timeout` / Transient，其他未分类内嵌错误报条目 `Protocol` / Unknown。这些结果不证明可以回滚。丢失回复、响应成功正文缺失或解码失败仍按上传状态和目标内容复核。

| 来源 | 映射到 |
|---|---|
| 404 / `NoSuchKey` / `NoSuchUpload` / `NoSuchVersion` | 条目 `NotFound` / Permanent |
| `BadDigest`（收到的 body 与 `Content-MD5` 不符，传输中损坏；ADR-0006 C14a） | 条目 `Corruption` / **Transient** —— 重发即可（`S3ProtocolFailure::corrupted_upload`） |
| `InvalidDigest`（`Content-MD5` 头本身格式错，是我们的请求错） | 条目 `InvalidInput` / Permanent —— 重发同样失败 |
| `InvalidPart` / `InvalidPartOrder`（Complete 的分段表与服务端持有的分段不符或乱序；ADR-0006 C15a） | 条目 `Conflict` / Permanent —— 同一分段表重发不会变 |
| 412 `PreconditionFailed`（`copy-source-if-match` / `If-Match` 不符）、409；416 `InvalidRange`（`UploadPartCopy` / 读取的范围源里已没有：源缩短或被替换；ADR-0006 C18） | 条目 `Conflict` / Permanent —— 源变了，重发不会变 |
| `EntityTooSmall`（非最后一段小于 5 MiB 最小分段；C15a） | 条目 `Corruption` / Permanent —— 分段本身错了 |
| `XMinioInvalidObjectName` | 通用映射。它的来源（MinIO 2023 拒绝对键以 `/` 结尾的目录对象发起 multipart）不会再出现：P7 D13（F5g）起目录对象只用单次请求写，对这种键的 `CreateMultipartUpload` 在协议层发出前就拒（见下「目录对象」），F5d 的专门映射已删 |
| **带 versionId 的** HEAD / GET 返回 405（该版本是删除标记）；`Current` 在版本化桶上也会钉成 versionId，所以普通读也属此类 | 条目 `NotFound` / Permanent |
| **带 versionId 的** GET 返回 400 且错误码 `InvalidArgument`（versionId 格式错） | 条目 `InvalidInput` / Permanent |
| 其余 400（`ExpiredToken`、region 错……；HEAD 没有错误码，其 400 一律在此） | 仍按通用映射（会话级）—— 这些关乎整个会话 |
| 不带 versionId 的 405 | 仍按通用映射（会话 `Protocol` / Unknown）—— DXN / SG 对不支持的操作也可能回 405 |
| **按 versionId 的** DeleteObject 被 Object Lock 拒绝：AWS 403 `AccessDenied`，MinIO 400 `InvalidRequest`（"Object is WORM protected"，RELEASE.2023-03-20 实测），或 `ObjectLocked`（ADR-0006 C17，`role_protocol/versions.rs`） | 条目 `PermissionDenied` / Permanent —— 只关乎这个版本；删指针版本时降级为告警 + 删除标记（`upload_pointer::delete`），不算传输失败 |
| **不带** versionId 的 DeleteObject 也被 Object Lock 拒绝（Ceph RGW / DXN：当前版本有 legal hold 时 403 `AccessDenied`，2026-09-25 实测；AWS / MinIO 加删除标记） | 条目 `PermissionDenied` / Permanent（映射不变）；删指针时（先按版本被拒之后）降级为告警、指针留在原处（`upload_pointer::Removal::Held`），不算传输失败 |
| Complete 之后删自己的指针失败（任何类别） | 映射不变；`publish_final_upload` 只告警、照常报已发布（对象已提交，重试会多一个版本；遗留指针下次 prepare 清） |
| 节流：429、503，或错误码 `SlowDown` / `ServiceUnavailable` / `Throttling*` / `TooManyRequests*` / `RequestLimitExceeded` / `RequestThrottled*` / `BandwidthLimitExceeded`（Complete 的 HTTP 200 内嵌错误见上文，P7 C3） | 会话 **`Throttled`** / Transient（此前是 `Connectivity`）。范围保持会话级，传输侧行为不变（引擎不按类别分支；`definite_refusal` 不含它，仍走 reconcile）。**列举**在生产者内按页退避（`src/storage/throttle.rs`：首个约 125–250 ms、翻倍、单次 ≤15 s、单个列举累计 ≤约 2 分钟，带抖动，取消即停），预算耗尽才是**该列举**的条目 `Throttled` / Transient（目录 `Unreadable`）；遍历把任何 `Throttled` 会话失败收窄为那个列举 / 那个子项的失败，**节流不结束遍历**（P7 评审现存问题 1） |
| 未写 `bucket_type=nas` 的 NAS 桶（P7 §14.2 N6）：条件 GET / `CreateMultipartUpload` / `CopyObject` / `UploadPartCopy` 回 501；`compat=ontap` 下 `ListMultipartUploads` / `ListParts` 回 403 | 类别不变（`Unsupported` / `PermissionDenied`，Permanent），诊断追加「add ?compat=ontap&bucket_type=nas」提示 |
| 501，或错误码 `NotImplemented`（任何状态）：存储不实现这个请求（ONTAP 9.19.1 NAS 桶的 `CreateMultipartUpload`、带 `If-Match` / `If-None-Match` 的 GET、对象桶与 NAS 桶之间的 `CopyObject`，2026-09-26 实测） | 条目 **`Unsupported`** / Permanent（此前落进通用 5xx，是会话 `Connectivity` / Transient，传输报成可重试的断连）。`definite_refusal` 含 `Unsupported` → PUT / CopyObject / Complete 被 501 拒算最终 key 未变、不对账；删指针版本被 501 拒 → 降级为普通删除 + 告警（`not_deletable_by_version`）；**列举**不再重发，报在该目录上（目录 `Unreadable`，遍历继续兄弟）—— 整个桶都不能列的存储因此逐目录报，不升会话（NAS 桶能列，没遇到过） |
| 其余 5xx（500 / 502 / 504 …，501 除外） | 会话 `Protocol` / Transient；有效 HTTP 错误不证明断连 |
| DXN 重试一个仍在完成中的 Complete：500 `InternalError`（"This multipart completion is already in progress"） | 通用 5xx：会话 `Protocol` / Transient —— 不是提交前的拒绝，`settle_completion` 查 `ListParts` |
| DXN 完成后的 `ListParts`：404 `NoSuchKey`（MinIO 回 `NoSuchUpload`） | 条目 `NotFound` / Permanent（同上第一行）—— 与 `NoSuchUpload` 一样进入按版本结算（C17） |
| 按 versionId 删除一个不存在的版本 | 成功（S3 / MinIO 回 204），不是错误 |
| 按 versionId 的 DeleteObject 回 405（存储不支持按版本删） | 条目 `Unsupported` / Permanent —— **不是**带版本读的「删除标记」`NotFound`（清理会把它当成已删）；删指针时降级为普通删除 + 告警 |
| describe 之后对象被替换（`read` / native bind / `observe_bound`） | 条目 `Conflict` / Permanent |
| 流式单 PUT（P7 §14.2 N3，`staged/streaming.rs`）：通道里的一块在读超时内没被服务器取走、或最后 1 字节送出后回复没来（看门狗，SDK 自己的超时对这个请求关掉） | 会话 `Connectivity` / Transient；写阶段（扣着最后 1 字节）失败 → 最终 key 未变；等回复超时 → HEAD 结算（NAS：与 prepare 时 HEAD 相同算未变）。扣住最后 1 字节超过 300 s → 放弃，publish 报 `Connectivity` / Transient、未变 |
| 流式单 PUT 回复的 `ETag` 是 32 位 hex MD5 形状（且非 SSE-KMS / SSE-C）却不等于边传边算的 MD5 | 条目 `Corruption` / **Transient**，最终 key 已变（对象已提交；重传即可） |
| 无条件读的桶上读回（P7 §14.2 N4，ETag 括号式）：某段响应的 `ETag` 不等于 HEAD 锚，或定锚的 HEAD 发现对象已不在；原生拷贝（N5）的锚不等于拷贝回复里的 `ETag`（设标签不改 ETag，2026-09-27 实测） | 条目 `Conflict` / Permanent（读的过程中被替换）；验证在发布之后，最终 key 已变 |
| 同上：内容（BLAKE3）或 HEAD 的大小与源不同，而 `ETag` 稳定 | 条目 **`Corruption` / Transient**，诊断写明写与读之间的替换无法排除（N0：保留 mtime 的 NFS 改写不改 ETag）；对象桶上的同类不符仍是 `Protocol` / Unknown（“published checksum mismatch”，不变） |
| `bucket_type=nas`：PutObject（缓冲或流式）回 404 `NoSuchKey`（路径上某段是文件）或 409 `NameCollision`（要写成文件的位置是目录） | 条目 **`Conflict`** / Permanent（名字冲突；不是 `NotFound`，也不重试）；对象桶上 404 仍是 `NotFound` |
| 目的端写不了的名字或大小（`StagedDestination::final_refusal`；`bucket_type=nas`：> 5 GiB 或大小未知、key 含空段 / `.` / `..` 段（服务器会静默改写到别的 key）、段 > 255 字节（服务器回看似可重试的 500）；P7 §14.2 N2） | `Preflight`、目的端、条目 `Unsupported` / Permanent，目的端任何请求之前；直接调角色时 S3 prepare 报同样的条目失败（Operation `Prepare`） |
| **无条件读的桶**（`bucket_type=nas`，ONTAP NAS 桶，P7 §14.2 N1；`role_protocol/unpinned.rs`）：范围 GET 的响应 `ETag` 不等于描述时的、`Content-Range` 总长不等于描述时的大小、`Last-Modified` 不同（两边都有时）、缺 `ETag`；读完后的 `HEAD` 看到别的 `ETag` / 大小 / `Last-Modified`，或对象已不在（`source.rs::confirm_unchanged`） | 条目 `Conflict` / Permanent（同 412）。对象桶上读 body 出错仍是会话 `Connectivity` / Transient（不变） |
| **无条件读的桶，body 读到一半断掉**：短于 Content-Length / Content-Range，或读 body 途中出错（连接重置）；之后发一次 `HEAD`（2026-09-27 协调决定，`storage/backends/s3/broken_body.rs`，真协议 `role_protocol/unpinned.rs`） | `HEAD` 看到别的 `ETag` / 大小 / `Last-Modified`（两边都有时）→ 条目 `Conflict` / Permanent（被替换：N0 测得替换提交后 0.3–0.7 s 服务器断开进行中的 GET，收到的是旧内容的干净前缀）；还是描述时的对象 → 会话 `Connectivity` / Transient（普通断连，重试，与钉住的读相同）；`HEAD` 本身失败 → 保留 `HEAD` 的范围 / 分类 / 可否重试（如对象已删 `NotFound` / Permanent、仍断网 `Connectivity` / Transient），诊断先写 body 怎么断的。2026-09-27 前一律报 `Conflict`（普通断连也不重试） |
| 请求 `Id(v)` 而 HEAD 回来的不是版本 v（存储忽略 `?versionId=`） | 条目 `Unsupported` / Permanent |
| 一个目录的列举翻页：续页 token / marker 绕回来过、连续空页超限（`paging.rs`，C22）；版本列举的截断页停在某 key 中间却没给 `NextVersionIdMarker`、且读不到文档序无法确定续点（F4，`version_order::UnknownResumePoint`） | **该目录**的条目 `Protocol` / Permanent（报在目录上，块 `Failed`，遍历继续兄弟；不结束会话 —— 之前 token 绕圈是会话失败，P7 评审现存问题 3） |
| 一个列举驻留的条目超过 500 万（`paging.rs`；整个读完的列举按列到的条数，流式 Current 只数前缀名集合与报过的 key、续页 token 另限 500 万，交出的对象不计） | 该目录的条目 `Capacity` / Permanent（同上） |

引擎（ADR-0006 C7）：同一进程里另一个传输正在写同一目的端文件（按（目的端点, 最终路径）的租约）→ Prepare 阶段
条目 `Conflict` / **Transient**，调用方可稍后重排。

### NFS

| 来源 errno | 映射到 |
|---|---|
| `EACCES` | `PermissionDenied(...)` |
| `EPERM` | `PermissionDenied(...)` |
| `ENOENT` (file) | `FileNotFound(...)` |
| `ENOENT` (dir) | `DirectoryNotFound(...)` |
| `ENOSPC` | `InsufficientSpace(...)` |
| 其他 | `NfsError(...)` |

上表是 legacy `StorageError` 路径。role 路径（`src/storage/backends/nfs/protocol.rs::classify_error`）直接从
nfs-rs 错误产出 `FailureClass` + `Transience`，并记下服务端状态名（诊断如
`NFS role failed: NFS4ERR_PERM (permission denied)`）。**先看 nfs-rs 的 `OperationOutcome` 包装**：
被包装的错误按恢复动作分类，里面的状态只用来命名（例如 `DoNotRetry` 包着 `NFS4ERR_PERM` 是
`Protocol` / Permanent，不是 `PermissionDenied`）。

| nfs-rs 错误 | FailureClass | Transience |
|---|---|---|
| `OperationOutcome` Retry / Remount | 按原始原因：断连 `Connectivity`、超时 `Timeout`、其他 `Protocol` | Transient |
| `OperationOutcome` Reopen | `Protocol` | Transient |
| `OperationOutcome` VerifyThenResume | `Protocol` | Unknown |
| `OperationOutcome` DoNotRetry | `Protocol` | Permanent |
| `Unsupported` | `Unsupported` | Permanent |
| NOENT 类（`is_not_found`） | `NotFound` | Permanent |
| `MNT3ERR_PERM` / `MNT3ERR_ACCES` / `NFS3ERR_ACCES` / `NFS3ERR_PERM` / `NFS4ERR_ACCESS` / `NFS4ERR_PERM`；`NFS3ERR_ROFS` / `NFS4ERR_ROFS`（只读文件系统 / 导出，例如 ONTAP `.snapshot`；分类里没有"只读"类，拒绝与 `ACCES` 一样永久；ROFS 此前是 `Protocol` / Unknown） | `PermissionDenied` | Permanent |
| `NFS3ERR_NOSPC` / `NFS4ERR_NOSPC`；`NFS3ERR_DQUOT` / `NFS4ERR_DQUOT`（配额） | `Capacity` | Permanent |
| `NOTEMPTY` / `EXIST` / `ISDIR` / `NOTDIR`（v3 / v4 同名；rename 要替换的目录非空、名字已在、目录与文件位置不符。MKDIR / CREATE 的 `EXIST` 在分类前各自处理，见下） | `Conflict` | Permanent |
| `NFS4ERR_FILE_OPEN`（别的客户端开着这个文件，同 CIFS `STATUS_SHARING_VIOLATION`） | `Conflict` | Transient |
| `NFS3ERR_XDEV` / `NFS4ERR_XDEV`（跨文件系统 rename，永远不行） | `Unsupported` | Permanent |
| `INVAL` / `NAMETOOLONG`（v3 / v4）、`NFS4ERR_BADNAME`（rename 进自己的子树是 `INVAL`） | `InvalidInput` | Permanent |
| `InvalidInput` | `InvalidInput` | Permanent |
| `Io` PermissionDenied / NotFound | `PermissionDenied` / `NotFound` | Permanent |
| `Io` ConnectionReset / ConnectionAborted / BrokenPipe / NotConnected | `Connectivity` | Transient |
| `Io` TimedOut | `Timeout` | Transient |
| 其他 `Io` / `Rpc` | `Protocol` | Unknown |
| `NFS4ERR_DELAY` / `NFS3ERR_JUKEBOX` / `NFS4ERR_GRACE`（`GRACE` 自 P7 C7 起，此前是 `Protocol` / Unknown）（服务端忙 / 重启后的恢复期。`NFS4ERR_DELAY`、`NFS4ERR_GRACE` 由 nfs-rs 先退避，用尽后返回原状态；role 列举首页前后都按列举的节流预算退避、保留缓冲从 cookie 续读（C7c；首页前由 `c0ff649` 补齐），预算用尽是该列举的失败；其他 role 路径的 `NFS3ERR_JUKEBOX` 仍立即浮出——待补） | **`Throttled`** | Transient |
| 其他服务端状态（如 `NFS4ERR_BADOWNER`、`NFS4ERR_STALE`） | `Protocol` | Unknown |

上面 `Conflict` / `Unsupported` / `InvalidInput` / `DQUOT` 这几行自 2026-09-27（NFS 收尾）起；此前落在最后一行 `Protocol` / Unknown。
目的端 prepare 的独占 CREATE 撞名（`Conflict`，没有状态名）仍改成 `Conflict` / Transient（别的写者的，重试即解，
`at_destination.rs::transient_collision`）；服务端给了状态名的 `Conflict`（如父路径上是文件 → `NOTDIR`）不改，永久。

`Connectivity` 经 `role_failure` 升为会话失败（metadata 阶段报 `SessionLost`，后面的族不再应用）；
经 `entry_scoped` 的调用方（可选元数据的 Required 读取）不升级。

namespace 角色的 `CreateDirectory`（MKDIR，只建一层，`src/nfs/role_namespace.rs`）也直接走这张表：此前它转发给 legacy
递归 `create_dir_all`，MKDIR 被拒经字符串包装成 `NfsError`，在 role 层是 `Protocol` / Unknown（可重试）且没有状态名；
现在 `ACCES` / `PERM` / `ROFS` 是条目 `PermissionDenied` / Permanent（诊断如 `NFS role failed: NFS3ERR_ACCES (access denied)`）。
MKDIR 前解析父目录的 LOOKUP 也按这张表（`role_lookup_fh`，`src/nfs/role_create.rs`；stale / 忙的重试与 legacy
`lookup_fh` 相同）：`ACCES` / `PERM` / `ROFS` → `PermissionDenied` / Permanent，`NOENT` → `NotFound`，断连 → `Connectivity`，
保留状态名（此前经 legacy `classify_role_error`，`NOENT` 以外一律 `Protocol` / Unknown）。
`EXIST` 不是失败：LOOKUP 该名字，是目录即成功；不是目录则删掉再建（rsync 语义，重试用尽 → `Conflict` / Unknown；REMOVE 回
`NOENT`，或回 `ISDIR` / `NOTEMPTY` —— 并发任务已删掉它并建好了目录 —— 都当作已删，下一次 MKDIR 见分晓）。
父目录缓存的句柄 `STALE`、忘掉缓存后父目录已不存在（外部删掉了本进程缓存过的目录）→ **同一次调用里重建父目录一次**
（逐层，下面的规则）再建这一层；重建后仍不存在 → `NotFound` / Transient；重建被拒报重建的失败。一开始就不存在的父目录
是 `NotFound` / Permanent（不重建）。

role 的写路径（staged 的 `create_empty_open` 即独占 CREATE、`Staged` / `Namespace` 的 `rename`）建缺失的父目录也不再用
legacy 递归 `create_dir_all`，而是 `role_create_all`：从句柄缓存里最深的一层往下逐层调上面的一层 MKDIR，并套用下节
“被拒但已是目录”的规则（被拒 → LOOKUP 该层：是目录 → 继续；探测 `Cancelled` / `Connectivity` / `Authentication` /
`Throttled` → 报探测的失败；否则报原来的拒绝）。于是写一个文件、其缺失的父目录在不可写的目录下 → Prepare 的条目
`PermissionDenied` / Permanent（此前 `Protocol` / Unknown，上游会重试），**报在被拒的那一层**（NFS 收尾起；此前报在
要写的文件上）：失败的路径是那一层，操作仍是原操作（Prepare / Publish / Namespace…），诊断写明为哪个条目建，如
``NFS role failed creating a missing parent directory of `a/ro/missing/sub/f` (Prepare): NFS3ERR_ACCES (access denied)``
（`NfsProtocolFailure::at_level`，`create_levels` 打上失败层，嵌套重建时保留嵌套调用报出的那层（更靠上的祖先）；
`Namespace::rename` 的诊断写目的路径）。与该层无关的失败（`Cancelled` / `Connectivity` / `Authentication` / `Throttled`）
不打层，报在原条目上；会话级失败不受影响。目的端 prepare 的 `transient_collision` 不再把它当撞名：打了层的 `NotFound` /
`Conflict` 保持原类别与 transience（`NotFound` 经 `transient_if_gone` 已是 Transient；`in_the_way` 是 `Conflict` / Unknown），
此前被改成 `Conflict` / Transient。只有 NFS 这样报；CIFS / HDFS / Local 的写路径建父目录失败仍报在原条目上。独占 CREATE 自己被拒也直接经 `classify_error`
（`ACCES` / `ROFS` → `PermissionDenied`，保留状态名）；父目录缓存句柄 `STALE` 且父目录已被外部删掉 → 同一次调用里
重建一次。legacy 调用方（`StorageEnum`、legacy `create_file` / `rename`）不变。

role 的 rename（`Namespace::rename`、staged 的发布 / 指针 rename，`src/nfs/role_rename.rs`，NFS 收尾）自己解析两个父目录
（`role_lookup_fh`，按上表）、发 RENAME 并直接 `classify_error`：此前它走 legacy rename，LOOKUP 与 RENAME 的错误都经字符串
包装，在 role 层一律 `Protocol` / Unknown（可重试）。现在被拒（`ACCES` / `PERM` / `ROFS`）是条目 `PermissionDenied` /
Permanent，`XDEV` → `Unsupported`，`NOTEMPTY` / `EXIST` / `ISDIR` / `NOTDIR` → `Conflict`，保留状态名；`STALE` /
`BADHANDLE` / `NOENT`（并发改名）忘掉缓存重试至多 3 次，用尽按最后的回答分类（`NOENT` → `NotFound` / Permanent）。

元数据角色的 SETATTR（mode / owner / 时间）也走这张表（K3b，`setattr_role`）；此前经 legacy 字符串包装，
被拒一律是 `Protocol` / Unknown、没有状态名、也从不升为会话失败。SETATTR 之前的 LOOKUP 与 stale 重试里的
re-lookup 仍走 legacy `classify_role_error`，失败时没有状态。

### CIFS

CIFS 只有 role-based 实现，不经过 `StorageError`；映射表在
`src/storage/backends/cifs/source.rs::classify_status`，产出 `FailureClass` + `Transience`：

| NTSTATUS | FailureClass | Transience |
|---|---|---|
| `STATUS_OBJECT_NAME_NOT_FOUND` / `STATUS_OBJECT_PATH_NOT_FOUND` | `NotFound` | Permanent |
| `STATUS_ACCESS_DENIED` | `PermissionDenied` | Permanent |
| `STATUS_WRONG_PASSWORD` / `STATUS_LOGON_FAILURE` / `STATUS_USER_ACCOUNT_LOCKED_OUT` | `Authentication` | Permanent |
| `STATUS_OBJECT_NAME_COLLISION` (mkdir 已存在) / `STATUS_DIRECTORY_NOT_EMPTY` (删非空目录) | `Conflict` | Permanent |
| `STATUS_SHARING_VIOLATION` / `STATUS_DELETE_PENDING` | `Conflict` | Transient |
| `STATUS_DISK_FULL` | `Capacity` | Permanent |
| `STATUS_INVALID_PARAMETER` / `STATUS_OBJECT_NAME_INVALID` | `InvalidInput` | Permanent |
| `STATUS_NOT_IMPLEMENTED` / `STATUS_NOT_SUPPORTED` / `STATUS_DEVICE_FEATURE_NOT_SUPPORTED` | `Unsupported` | Permanent |
| `STATUS_CANCELLED` | `Cancelled` | Transient |
| `STATUS_IO_TIMEOUT` | `Timeout` (session failure) | Transient |
| `STATUS_NETWORK_NAME_DELETED` / `STATUS_NETWORK_SESSION_EXPIRED` | `Connectivity` (session failure) | Transient |
| `STATUS_NOT_A_DIRECTORY` (0xC0000103，目录 open 命中文件) | `Conflict` | Permanent |
| `STATUS_CANNOT_DELETE` (0xC0000121) | `PermissionDenied` | **Unknown** |
| 其他 NTSTATUS / 非状态类 smb 错误 | `Protocol` | Unknown |

最后两个状态不在固定的 smb-rs `Status` 枚举里，`classify_status` 先按裸 `u32` 匹配，再走
`Status::try_from`。`STATUS_CANNOT_DELETE` 的 transience 是 `Unknown` 而不是 `Permanent`：
只读属性是永久的，但被映射/占用的文件会自己恢复，服务端不区分两者，写死 `Permanent` 会让
后者永远不重试。

非状态类 smb-rs 错误：`NotFound` → NotFound；`MissingPermissions` → PermissionDenied；
`InvalidArgument` → InvalidInput；`UnsupportedOperation` → Unsupported；`Cancelled` → Cancelled；
`Error::network_failure()` 为 ConnectionLost / SessionInvalidated → session 级 Connectivity，为 TimedOut → Timeout；传输封装自身不证明断连。主动 ConnectionClosed 和无网络原因的运行时关闭保持 Protocol / Unknown。
legacy 的"`OBJECT_NAME_COLLISION` 当成功"已随 #150 删除：role 返回 `Conflict`，由调用方决定是否幂等。
**role 列举 (P7 C9)** 不改分类，只决定重不重来：smb-rs 重连后不重开目录句柄，旧句柄上的请求报
`InvalidState` ("stale share generation"，恢复期内的 #79 也是它) 或 `StaleObject`，服务端回
`STATUS_FILE_CLOSED` / `STATUS_INVALID_HANDLE` —— 四者都落在 `Protocol` / Unknown。首页交出之前按
"句柄失效"重开目录从头读 (50 ms / 250 ms / 1 s，至多 3 次)；之后已读到的先交出，列举以原分类结束，遍历记
`Interrupted`；连接类仍升会话。读完之后关句柄失败只记 warn。
`classify` 产出的 diagnostic 是 `CIFS {Operation} failed: {smb 错误 Display}` (去掉 NUL)：
smb-rs 的 Display 只含 NTSTATUS / 传输原因 / UNC 路径，不含凭据。之前是固定文案
"CIFS entry operation failed"，`Protocol` 兜底一旦命中就无从定位 (2026-09-18 的中途丢流
问题就是靠这行文本才找到的)。

### Local

| std::io::ErrorKind | 映射到 |
|---|---|
| `NotFound` | `FileNotFound(...)` 或 `DirectoryNotFound(...)` (按上下文) |
| `PermissionDenied` | `PermissionDenied(...)` |
| 其他 | `IoError(...)` |

### 列举：整个目录失败 vs 单个子项失败（role-based `Namespace` 的 `List`，P7 §8）

契约：只有**关乎目录本身**的错误让整个列举失败；某个子项描述不出来时报成该子项的条目失败，兄弟照常交付，
backend 把它放进 `ListingPage::failures`（`ChildFailure`），遍历把它报成 `Failure{scope: Child}`，计入块的 `counts.failed_children`，
目录的 `outcome` 仍是 `Complete`（P7 C2）；整个列举失败才是 `Failure{scope: Listing}` + `outcome: Unreadable`。
Local 早已如此；CIFS / NFS / HDFS 于 P7 评审发现的现存问题 2 修复；S3 的 size 缺失 / 为负、键越出前缀于 P7 C3 修复
（此前是**会话**失败）。

**不是失败的两种**（P7 C3）：
- **消失**：列举的子项失败 class 为 `NotFound` 且路径不是目录本身（唯一谓词 `listing::is_vanished`；
  `ChildFailure::vanished` 构造）= 列举返回了、描述时已不存在（Local `readdir` 后 `lstat` 得 ENOENT）。遍历计入
  `vanished`、不发项。观察时（元数据角色、`read_link`）的 `NotFound` 先 `stat` 确认子项本身不在才算消失，子项还在则
  是 `Conflict` / Transient 的子项失败（xattr 在列举与读取之间被删之类不能让活文件“消失”）。父列出后自己列举时
  `NotFound` 的子目录是空的 `Complete` 块（`DirectoryListed.vanished`）+ `vanished_listings`。**遍历根** `NotFound`
  仍是列举失败。`delete_tree` 把消失的子项当作已不存在（不报、不标记目录不完整）。
- **节流**：见上面 S3 表的节流行；超预算只是该列举的失败。

**无名子项**：名字拼不出路径的子项，`ChildFailure { name: None, raw_name: Some(原始字节) }`，失败的路径是**目录**，
诊断是原因 + `raw name "<转义字节>"`，`EntryFailureIdentity` 由后端 + 目录 + 原始名派生（`ChildFailure::unnamed`）。
消费方规则：这样的失败让该目录已知的直接子项都不参与删除（`ScanFailure` 文档）。

| 情况 | 范围 | FailureClass / Transience |
|---|---|---|
| 目录打不开 / 读不了、READDIRPLUS 流出错、HDFS `getListing` 失败（重试预算用尽或不可重试）、遍历根不存在 | 整个列举（报在目录上，块 `Unreadable`；`Connectivity` 照常升会话） | 按上面各 backend 的映射 |
| HDFS 列举（P7 C8）：列举前不再 `get_file_info`；目录不存在 → `getListing` 的 `FileNotFound`；列的是文件（NameNode 回该文件自身的 status）→ 不是目录 | 整个列举，首页之前 | `NotFound` / `InvalidInput`，Permanent |
| HDFS 列举中途的可重试失败（连接断开等 I/O、单批 `getListing` 超过 5 s）：首页前后都一样，重新打开列举、跳过最后读到的名字及之前的（按 NameNode 的有符号字节序；hdfs-native 不公开 `startAfter`，所以只在失败时重读此前的批），从它之后继续；退避 250 ms–2 s，无进展时至多 4 次，读到新名字即续满预算。子项从不重复交出 | 续上则无失败；不可重试或预算用尽 → 整个列举，先交出已读到的子项，块 `Interrupted { delivered }`（一项未交出则 `Unreadable`） | 按 HDFS 映射（I/O 类预算用尽后照常升会话） |
| 已交出若干子项之后读目录失败（Local `getdents` 出错，P7 C5：此前记成目录上的子项失败，且 rustix 出错后不再给条目，列举会被读成“完整”） | 整个列举，先交出已读到的子项，块 `Interrupted { delivered }`；一项都没交出则 `Unreadable` | 按 Local 映射（`EIO` 等 → `Protocol` / Unknown） |
| 列举返回的子项在描述 / 观察时已不存在 | 不是失败：`vanished` | `NotFound`（只用于分类） |
| Local 名字不是 UTF-8 / 拼出的路径超长 | 无名子项（`raw_name` = Unix 原始字节，Windows UTF-16LE） | `Unsupported` / Permanent |
| NFS / CIFS 名字含 U+FFFD（nfs-rs、smb-rs 有损解码，原名已丢，按它拼出的路径指不到原条目；真含 U+FFFD 的名字无法区分，一并报） | 无名子项（NFS 无原始字节；CIFS `raw_name` = 解码后的 UTF-8） | `Unsupported` / Permanent |
| NFSv3 READDIRPLUS 某项省略属性或句柄：有句柄则 GETATTR；缺句柄则用当前列举目录句柄 LOOKUP 子项 basename，回复缺属性再 GETATTR；补齐后才描述条目 | 补齐成功则普通子项，无失败；完整条目不增加 RPC | 无失败 |
| 上述 NFSv3 补齐 LOOKUP / GETATTR 失败 | 子项；连接 / 节流 / LOOKUP 使用的父目录句柄失效则交给已有列举恢复预算（同下方 READDIRPLUS 失败行）；GETATTR 的子项 stale 不误判为父目录失效 | 保留 LOOKUP / GETATTR 自身分类和状态；`NOENT` → `NotFound` = 消失，`ACCES` → `PermissionDenied`；空 LOOKUP 句柄 → 子项 `Protocol` / Unknown |
| NFSv4 列举项缺属性或句柄（原有行为不变） | 子项（报在子项路径；名字拼不出 `StoragePath` 时报在目录上） | `Protocol` / Unknown |
| NFSv3 READDIRPLUS 列出名为 `.snapshot`、没带属性的项（ONTAP 卷根，P7 C7b）：LOOKUP（+ GETATTR）确认是目录 → 隐藏（`internal_hidden`，不是失败）；不是目录 → 普通子项。LOOKUP / GETATTR 失败 → | 子项；会话 / 节流 / LOOKUP 用的目录句柄失效则按 READDIRPLUS 失败结束读取（同下一行） | LOOKUP / GETATTR 自己的分类与状态（`classify_error`；`NOENT` → `NotFound` = 消失） |
| NFS 列举（P7 C7 / C7c）READDIRPLUS 读目录失败：句柄不再指向目录（`STALE` / `BADHANDLE` / `FHEXPIRED`，或并发改名的 `NOENT`）→ 下钻提示失效则按路径解析一次，否则忘掉缓存的句柄再解析，至多 3 次；服务端忙（`DELAY` / `JUKEBOX` / `GRACE`）→ 列举的节流预算内退避；nfs-rs 认证可安全重发的传输失败（`RecoveryAction::Retry`，或裸的连接重置 / 超时）→ 250 ms / 1 s / 2 s 至多 3 次；cookie 被拒（`BAD_COOKIE` / `NOT_SAME`）→ 从目录开头读，至多 3 次。**首页前后**（C7c，首页前由 `c0ff649` 补齐）都保留已攒缓冲，从最后一个完整回复之后的 cookie 续读（句柄变了则从开头），按 `(fileid, 名字)` 跳过已接收的；去重记录完整时，每接收新子项才续满预算（节流总时长不重置）。超过 2^18 项后永久停止去重：已交出首页则不再续；尚未交出时可丢未发布缓冲、从头有界重试，不再补预算 | 续上则无失败；否则整个列举，先交出已读到的子项，块 `Interrupted { delivered }`（一项未交出则 `Unreadable`）。可安全重发的传输失败在首页之后只让该列举失败（nfs-rs 认证可在现有会话上重发，不必重挂）；首页之前重发用尽、或 nfs-rs 要求重新挂载（`Remount`）的照常升会话 | 按 NFS role 映射（C7 起 READDIRPLUS 的错误直接经 `classify_error`，保留状态名；此前一律 `Protocol` / Unknown） |
| NFS 列举（C7c）同一次读取内 cookie 重复（服务端 cookie 循环） | 整个列举，先交出已读到的子项，块 `Interrupted`（一项未交出则 `Unreadable`） | `Protocol` / Permanent（状态 `DIRECTORY_COOKIE_REPEATED`）；cookie 被拒 / 续读答空末页的从头读用尽时是原状态 / `EMPTY_AFTER_COOKIE`，`Protocol` |
| CIFS 子项的身份字节超出模型上限（造不出 `SourceIdentity`） | 子项 | `Protocol` / Permanent |
| HDFS 子项的 status 转换不了（时间超出 `i64` 纳秒等）、路径拼不出 `StoragePath` | 子项；不是本目录直接子项的（越出根、嵌套）或拼不出的报在目录路径上 | `Protocol` / Permanent |
| S3 列举（P7 C6/C11b，当前对象与历史列举）的一页节流：同一 continuation token / marker 按有界退避重发（每个列举累计约 2 分钟）；其他瞬时失败（5xx 但不含 501、超时、连接断开）：同一 token 重发至多 3 次（250 ms / 1 s / 2 s，读到一页即续满），首页前后一样，不从头重列、不重复交出 | 续上则无失败；节流超预算 → 该列举 `Throttled` / Transient；瞬时失败重发用尽 → 保留原作用域（会话级的照常升会话）；首页之后失败的当前对象列举块 `Interrupted { delivered }` | 按 S3 映射 |
| S3 当前对象列举（P7 C6）翻页 token 回绕 / 连续 16 空页 / 驻留的前缀名 + 报过的 key 超 500 万、续页 token 超 500 万（对象不计，重复前缀只记一次）：先交出已列到的页（触发的那一页不交出），再以该目录的失败结束（不结束整场） | 整个列举，块 `Interrupted { delivered }`（一项未交出则 `Unreadable`） | `Protocol` / Permanent；超上限 `Capacity` / Permanent |
| S3 历史列举（P7 C11b）目录内物化记录超过 500 万 | 整个列举；尚未交出 key，`Unreadable`，兄弟目录继续 | `Capacity` / Permanent |
| S3 连接时 `GetBucketVersioning` 的超时 / 网络 / 408 / 429 / 5xx（SDK 重试后，501 除外），或 HTTP 2xx 解码失败（含 SDK `ServiceError` 包装） | role 连接失败；`BackendConnectError::session_failure()` 保留分类 | `Connectivity` / Transient |
| S3 历史中某条记录的 tags / 元数据观察失败（含 `Required`） | 仅该 `VersionRecord.metadata` 记 `Failed`；其余记录与 key 仍交付 | 原观察的 class / transience |
| S3 对象 size 缺失 / 为负（`role_protocol/listing.rs` 逐项解码为 `S3RejectedEntry`） | 子项（报在对象路径）；版本列举里这个 key 的全部版本都不列 | `Protocol` / Permanent |
| S3 键 / 公共前缀越出存储根，或越出所列目录（服务端无视 prefix） | 无名子项（`raw_name` = 服务端给的键） | `Protocol` / Permanent |

### 目录对象（P7 F5）

| 情形 | 映射 |
|---|---|
| 传输的最终路径以 `/` 结尾、目的端不存目录对象（Local / NFS / CIFS / HDFS）；或源路径以 `/` 结尾、源端不存 | `transfer` / expert 两个半边都在 **Preflight** 报该路径上的条目 `Unsupported` / Permanent，任何 I/O 之前（以前 HDFS 在 Prepare 报 `InvalidInput`、CIFS 空段检查同样） |
| 扫描根自己的目录对象有内容 | 该键（`<根>/`）上的 `Failure{Child}`，`Unsupported` / Permanent（零字节的忽略） |
| S3 存储根自己的对象（URL 前缀本身）有内容 | 根路径 `""` 上的子项失败，`Unsupported` / Permanent（零字节的忽略） |
| `stat` 以 `/` 结尾且对象不存在 | `NotFound`（算 vanished），不再是 `InvalidInput` |
| 目录对象（最终路径以 `/` 结尾）写到 S3、一次请求装不下：> 5 GiB，或源大小未知（P7 D13，F5g） | `transfer` 在 **Preflight**（描述源之后、目的端任何 I/O 之前）报该路径上的条目 `Unsupported` / Permanent，不回退、无续传；expert 目的端半边对 > 5 GiB 同样（大小未知在那里本来就是 Describe 的编排失败 “source has no byte size”）；S3 目的端 prepare 自己也在 I/O 之前同样拒（`Prepare` 阶段，直接调用角色时） |
| 以 `/` 结尾的键（含存储前缀拼上后以 `/` 结尾的）上的 multipart | 永不发出：role 协议 `begin_multipart` / `complete_multipart` 回条目 `Unsupported` / Permanent；legacy `create_multipart_upload` / `multipart_begin` / multipart rename / 可续传路径（接管已开的上传之前）/ `complete_multipart_upload` 回 `UnsupportedType`。都在任何请求之前（之前 MinIO 回 400 `XMinioInvalidObjectName`，RustFS 1.0.0 把完成的上传存成去掉 `/` 的键、覆盖同名文件） |
| H1 删除标记（`transfer::write_delete_marker`）：目的桶版本此刻不是 `Enabled`，或目的端不存删除标记 | Publish 的条目 `Unsupported` / Permanent；与同一文件的传输抢租约 → Prepare 的 `Conflict` / Transient；根或 artifact 路径 → `InvalidInput`；发出前取消 → `Cancelled`；**DeleteObject 发出之后**（它自己超时 / 5xx，或读不到删除后的记录）→ 该键的条目、类别照旧、`Transience::Unknown`（结局未知，重放前比对目的端历史）；删除前后该键都没有新标记、最新也不是标记 → `Protocol` / Permanent（RustFS 对未记版本的 `d/`） |

### 递归建目录（`storage::create_directory_all`，backend 无关）

逐层 `Namespace::create_directory`；某层的失败按下表决定报什么。探测 = 对该层的一次 `Stat`。

| 该层 `CreateDirectory` 的结果 | 探测 | 报告 |
|---|---|---|
| `Ok` | 不探测 | 成功 |
| 条目 `Conflict`，中间层 | 不探测 | 成功（下一层自会失败） |
| 条目 `Conflict`，叶子；或条目 `PermissionDenied`，任一层（服务端先查权限再查重名，c7582a0） | 是目录 | 成功 |
| 同上 | 不存在 / 不是目录 / 因这个条目失败（`NotFound`、`PermissionDenied`、`Protocol`、`Internal` 等） | 原来的 `Conflict` / `PermissionDenied`（报在该层） |
| 同上 | `Cancelled`、会话失败（`Session`，或条目级 `Connectivity` / `Authentication`）、`Throttled` | **探测自己的失败**（操作、作用域、类别、Transience 都是探测的）：取消是信号（R10），断连 / 忙与条目无关，不冒充永久拒绝 |
| 其他（会话级失败、其他类别） | 不探测 | 原样 |

NFS 真机（2026-09-27，已存在的目录、父目录调用者不可写）：DXN-2 v3 / v4.0 对 MKDIR 先查权限回 `ACCES`（→ 探测 → 目录 → 继续），
ONTAP v3 / v4.0 / v4.1 先查重名回 `EXIST`；ONTAP `.snapshot` 下新建回 `ROFS`（→ `PermissionDenied`）。

## 改 error 时

1. **不要随便加新变体**。当前 29 个覆盖 95% 场景。
2. 加变体必须 PR 说明：为什么不能用现有变体表示。
3. 改映射规则 (例如把 `S3 5xx` 改 retry → deny_list) 必须同步：
   - 本 doc 表格。
   - [storage-{nfs,s3,cifs,local}.md](.) 对应段。
   - 单测在 `src/{nfs,s3,cifs,local}.rs` 内。
4. 调 `reviewer` agent 复查映射一致性。

## 已知陷阱

| 陷阱 | 应对 |
|---|---|
| 把 `Cancelled` 当错误处理 | 是信号不是错，上游应识别 |
| `OperationError(String)` 滥用 | 应映射到具体变体，OperationError 是兜底 |
| S3 404 重试 | 已修，必须 → FileNotFound |
| NFS EACCES 重试 | 已修，必须 deny_list |
| 错误信息中泄漏密码 / ak/sk | URL 必须先过 `url_redact.rs` |
