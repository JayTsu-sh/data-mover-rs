# 真实测试环境总表

所有实验室真机环境的**唯一目录**：能测什么、我们能写到哪里、凭据在哪个文件、在哪台机器上跑、已知差异、批准状态与撤销办法。
不只给 P7 用，任何功能的真机验证都从这里选环境。

- **本文件不含任何密码 / 密钥。** 凭据只在两处：仓库外的 `~/.config/data-mover-rs/lab-environments.md`（mode 600，总表），
  以及仓库内 gitignored 的 `.claude/skills/**/.env`（skill 实际读取的）。按主机名查凭据，别按行号。
- 环境是**共享**的：只写下表“我们的写入范围”列出的位置；其他桶 / 导出 / 共享都是别人的。
- 新环境、新的写入范围、新的批准：同时更新本文件与 `lab-environments.md`。

## 1. 一览

| 类型 | 环境 | 协议 / 版本 | 从哪跑 | 我们的写入范围 | 选择方式 |
|---|---|---|---|---|---|
| CIFS | ONTAP FAS2750 SVM `lizy` | SMB 3.x（签名） | WSL | share `ontap_lisaauto_cifs` 下的测试目录；匿名测试 share `dm_anon_share`；只读 share `dm_ro_share`（只读，不写） | `.claude/skills/e2e-cifs/.env` |
| NFS | ONTAP FAS2750 SVM `lizy` `/ontap_lisaauto_nfs` | **v3** | **10.131.9.10（root）** | 导出下的测试子目录 | `e2e-nfs/.env` 的主机 / 导出，URL 不带 `noresvport` |
| NFS | 同上 | **v4.0、v4.1** | WSL | 同上 | `e2e-nfs/.env`（`NFS_OPTIONS` 里 `version=4.0` / `4.1`） |
| NFS | DXN CI `10.128.135.141:/labenv-nfs` | **v4.0** | 已加入导出允许列表的 CI runner | 仅 `data-mover-ci/<run-id>/` | `run-nfs40-contract.sh` 记录挂载回执，`cleanup-run.sh --non-hdfs` 核对挂载并复查目录已删除 |
| NFS | DXN-2 `10.128.136.211:/nfs` | **v4.0**（2026-10-28 复测；v3 待复测） | 10.131.9.10 | `data-mover-test/integrity-plan/`（用户批准创建并保留） | `nfs://10.128.136.211/nfs:/data-mover-test/integrity-plan?version=4.0&noresvport=true&uid=0&gid=0`；旧 profile 的 `/nfv3_v4` 已不存在 |
| NFS | openfs m1-source（`10.131.5.221` / node1 直连 `192.168.131.214`） | v3 | WSL（慢）/ node1 | 已有导出下的子目录（不建新导出） | URL 见 §3.3 |
| SMB | openfs m1-source / m1-target | SMB | — | — | guest 登录目前失败（§3.3） |
| S3 | MinIO（VM 102） | S3 | WSL | 桶 `data-mover-test`；临时版本桶 `data-mover-*`（用完删光） | `.claude/skills/e2e-s3/.env` |
| S3 | ONTAP S3 对象桶（SVM `lizy`） | S3 | WSL | 桶 `data-mover-test`（无版本）、`data-mover-test-ver`（开版本） | `e2e-s3/ontap/.env`（`S3_COMPAT=ontap`；`S3_BUCKET` 换桶） |
| S3 | ONTAP S3 **NAS 桶** | S3（平铺列举**无序**；NAS profile `?compat=ontap&bucket_type=nas`） | WSL / 10.131.9.10 | 桶 `data-mover-nas`（跑完删光；GB 级对象在下个 :05 快照前删） | `e2e-s3/ontap/.env` + `S3_BUCKET=data-mover-nas S3_BUCKET_TYPE=nas`（`nas_matrix.sh` 自己设） |
| S3 | RustFS 1.0.0（VM 105） | S3 | WSL（管理网 9001） | 桶 `data-mover-test`；临时 `data-mover-*` 桶 | `e2e-s3/rustfs/.env` |
| S3 | DXN-1（Ceph RGW Octopus） | S3（8184 明文；8182 HTTPS 自签证书，要 `S3_USE_HTTPS=true S3_TLS_VERIFY=false`） | WSL | 桶 `data-mover-test`（**永不开版本**）；临时桶（长期批准） | `e2e-s3/dxn/.env`（`S3_COMPAT=dxn`）+ `S3_LOCATION=magnascale:tos_placement` |
| S3 | StorageGRID 11.5.0（独立租户 `data-mover-test`） | S3（明文 HTTP） | WSL | 桶 `data-mover-test`（无版本）、`data-mover-test-ver`（开版本）；租户内临时 `data-mover-*` 桶（用完删光） | `e2e-s3/storagegrid/.env`（`S3_COMPAT=sg` → `?compat=sg`） |
| HDFS | 共享 Kerberos 集群 `hdfscluster` | HDFS HA | 已配置共享隧道的 CI runner | 仅 `/tmp/terrasync-nightly/terrasync-lab-ci/data-mover-{nightly,release}/<run-id>/hdfs` | `LAB_HDFS_MODE=shared`，仅注入本轮客户端连接故障，维护窗口由操作员切换 |
| HDFS | 独立 Kerberos 集群（NameNode VM 301、304） | HDFS | **runner VM 102**（无需逐次批准，2026-09-27 起） | 运行根 `/tmp/data-mover-{nightly,release}/<run-id>/hdfs` | `LAB_HDFS_MODE=dedicated`，切换需显式设置 `LAB_HDFS_ALLOW_FAILOVER=true`，见 [实验室说明](../../tests/lab/README.md) |
| 性能 | node1 + m1-source 53M 树 | NFSv3 | node1 | 只读遍历 | 见 §4 |
| Local | WSL 本机 | — | WSL | 临时目录 | `make ci` / e2e-local |

CI 运行目录中的 `<run-id>` 必须是本次工作流的唯一标识，前缀与运行类型一致。
上表记录 CI 脚本使用的范围，不授予额外的设备访问或服务操作权限。撤销这两项共享配置时，先按原挂载回执或原隧道清理本次运行目录，再停用对应 runner 配置。

**多版本 / 非多版本**：S3 的 ONTAP、RustFS、DXN、StorageGRID 都要在两种桶上各验证一遍（用户 2026-09-26）：ONTAP 用 `data-mover-test-ver` /
`data-mover-test`；RustFS、DXN 用 `data-mover-test` + 临时版本桶。NAS 桶不支持版本。

## 2. 按环境

### 2.1 ONTAP FAS2750（ONTAP 9.19.1，共享集群）

- LIF：`10.128.61.200`（node 01）、`10.128.61.201`（node 02）；管理 REST `https://10.128.61.20`（admin）。SVM `lizy`。
- **CIFS**：share `ontap_lisaauto_cifs`，本地用户 `lisauser`；匿名测试 share `dm_anon_share`（SVM 的 `guest-unix-user=pcuser` 自 2026-09-16 起保留）。
  **只读测试 share `dm_ro_share`**（2026-09-27 用户批准建）：路径 `/ontap_lisaauto_cifs/dm-ro-share`（目录 777、属主 root —— 只读完全由
  share ACL 决定），share ACL 只有 `lisauser` = `read`。里面的只读夹具经可写 share 写入 `ontap_lisaauto_cifs/dm-ro-share/`。用于证明
  只读账号能列举根以下、能读源文件（smb-rs #85 / #88），并确认写被拒。撤销：删除 share `dm_ro_share`（REST
  `DELETE /api/protocols/cifs/shares/{svm uuid}/dm_ro_share`），再经可写 share 删掉目录 `dm-ro-share`。
  QUERY_DIRECTORY 支持 `FileIdFullDirectoryInformation`，CREATE 回 `QFid` → 身份 `StableWithinBackend`。任何 CIFS 改动必须在这里过 e2e-cifs。
  符号链接夹具只能经 NFS 建（REST files API 不收 symlink）。
  **`dm_ro_share` 常驻夹具**（2026-09-27 经可写 share 用 `transfer_resume --destination smb:dm-ro-share` 写入，**不要改动**；
  `tests/cifs_readonly_contract.rs` 的 `FILES` 表逐字节比对，e2e-cifs 设 `CIFS_REAL_RO_SHARE=dm_ro_share` 时跑）：

  | 路径 | 字节 | BLAKE3 | SHA-256 |
  |---|---|---|---|
  | `a.txt` | 38 | `8c2dbc5b9c45c77296fd2bc6ded6791b70e54b86d89c7806cb15b4fcb14b490d` | `c38f15512d489c400fd0a0d7260207672eaccb2be01e776aba32d0fe87841d09` |
  | `sub/b.bin`（随机） | 1048576 | `ac4ff1a39bc52058c8d24756a28778c3a3e532fd5e6b4f0dfc50806007bc8129` | `21da5395be5bb9fe8dfbb642612a0434ee12c363d0ce64f5c57d6d30a1158adb` |
  | `sub/deeper/c.txt` | 61 | `fb3d16b4220e60df62c79646cedf88e3b087d22934c3b02e57e095fb183904dc` | `a022bc83682237da9beea7cec3da79273ec32c507c27081dc276896357c0c6a8` |
  | `sub/deeper/deepest/d.bin`（随机，9 MiB + 12345，跨多个读块） | 9449529 | `e36e3405ed4abd6e53ea880c019871ca4d9ba4e21c7e3a9d45cd19f969bf45c3` | `4cd8c077b2b9006087a1297f6564ca372b44e0b63e9ef0e986131c1236ca6d3c` |

  外加目录 `sub`、`sub/deeper`、`sub/deeper/deepest`，共 7 个条目。夹具丢了或被改：本地造同样内容做不到 (随机字节)，
  需重新生成、经可写 share 写入，并同步更新上表与 `FILES` 表。
- **NFS**：卷 `ontap_lisaauto_nfs`（junction `/ontap_lisaauto_nfs`，unix，export policy default）。v3 / v4.0 / v4.1 都开着。
  - `mount_rootonly` 开着：**WSL 经 NAT 改写源端口，v3 MOUNT 被拒**（`AUTH_TOOWEAK` / “could not parse response due to bad status”）→ v3 在
    10.131.9.10 上以 root、特权端口跑（URL 不带 `noresvport`）。**不要改 SVM 设置**。v4.x 从 WSL 用 `noresvport=true`。
    2026-10-12 复跑发现旧 profile 显式 `noresvport=true`，在 root Ubuntu 构建机也会使用临时端口而被拒；
    改为 `version=3&noresvport=false` 后完整 runner 5,602 项、零失败，目录契约与清理均通过，源 / 目标 LIF
    各只读 depth-1 也均 9 项零失败。nfs-rs 0.8.6 不写 `noresvport` 时默认 `false`；复用 profile 时务必核对，
    不能仅凭服务可达或当前用户为 root 推断已经使用保留端口。此次未改服务或代码。
  - 卷根的 `.snapshot`（P7 C7 查清，C7b 修）：ONTAP 的 NFSv3 READDIRPLUS 列出它（未查 / 未改 SVM 设置），带句柄、**不带属性**；
    NFSv4 的 READDIR 不列它。它与卷根 fsid 相同（快照各自的 fsid 才不同），从任何目录 LOOKUP 都是同一对象，名字被保留
    （MKDIR `.snapshot` 回 `EXIST`），`~snapshot` 在 NFS 上 `NOENT`。C7b 起 role 遍历在 v3 上 LOOKUP 它、确认是目录后隐藏
    （`hidden=1`，不下钻）：2026-09-26 整个导出 v3 / v4.0 / v4.1 都是 listed 5399、0 失败、路径集合逐行相同（此前 v3 是
    listed 5400 = 5399 + 1 个 `Protocol` 子项失败）。历史旧扫描器比较见 P7 设计记录。
    有快照的卷（例如 `/dm_s3_nas`，只读探过）里快照子项 v3 READDIRPLUS 同样不带属性。
    `.snapshot` 是只读文件系统：在它下面 MKDIR 回 `NFS3ERR_ROFS` / `NFS4ERR_ROFS`（2026-09-27），`e2e-nfs` 的
    `NFS_RO_PATH={scratch}/.snapshot` 拿它当只读导出的替身（只尝试建目录、必被拒）；没有真正的只读 NFS 导出。
  - **2026-10-28 ACL 跨版本真机对照**：当前 ONTAP 的 RPC 列表未公布 `nfs_acl`（100227），NFSv3 上给测试文件或目录添加 POSIX ACL 的 `setfacl` 返回 `Operation not supported`。
    基本 `0640` 文件经生产库 v3→v4.1 拷贝后，内容 SHA-256、uid/gid/mode 与原生 NFSv4 ACL 均相同。
    随后通过 v4.1 视图给源文件加入 `A::42421:r` 命名 ACE，再经 v3 读取并拷贝，目标丢失该 ACE，而内容和 mode 仍相同。
    这不是扩展 POSIX ACL 转换成功的证据：v3 对 `system.posix_acl_access` 返回 `EOPNOTSUPP`，`getfacl` 只显示 mode 派生的三个基本条目。
    拷贝明确报告 `Acl: Unsupported`；compare 即使 `plan.acl=true` 也报告 `ignored=[Acl { source: None, destination: Some(NfsV4) }]`，因此 `matches=true` 不证明 ACL 相同。
    夹具保留在 `/ontap_lisaauto_nfs/data-mover-test/integrity-plan/ontap3-to-ontap41-20261028/{source,destination}/access.bin`。
- **S3**（SVM `lizy` 的 object store server `s3lizy.com`，`http://10.128.61.200:80`，path-style），用户 `data-mover-test`（只在 `e2e-s3/ontap/.env`）：
  - `data-mover-test`（无版本，FlexGroup `fg_oss_1790405106`）、`data-mover-test-ver`（开版本，`fg_oss_1790405136`）：两个卷是建桶时 ONTAP 新建的
    （FAS2750_01_SSD_1 × 3 成员，thin 100 GB），后台重删 + 压缩。我们的用户**不能建桶**，脚本要用已有桶、跑完清空。
  - `data-mover-nas`：NAS 桶，FlexVol `dm_s3_nas`（`/dm_s3_nas`，20 GB thin，unix 777，重删 + 压缩；S3 用户映射到 `pcuser`）卷每小时 :05 打快照 `.snapshot/hourly.*`，GB 级测试对象要在下个快照前删掉，否则删除后空间要等快照轮转才回来）。
  - 该用户也能**读** `ontap-lisa-auto-bucket`（那个桶的原有策略放行）——**只写我们的三个桶**。
  - **NAS 桶**（2026-09-26 curl + staged 矩阵 + N0 实测，详见 `storage-s3.md`「ONTAP S3 NAS 桶实测行为」）：PUT 回复 `ETag` 是 MD5，
    HEAD / GET / 列举 / 拷贝回复是由 mtime + size 派生的不透明值；条件 GET 与 `CreateMultipartUpload` 501，`ListMultipartUploads` /
    `ListParts` 403；单 PUT 原子（中途断开保留旧对象），5 GiB + 1 也收；同桶 CopyObject 是克隆，对象桶 ↔ NAS 桶的拷贝 501。
    **用 NAS profile**：URL 加 `?compat=ontap&bucket_type=nas`（`e2e-s3/ontap/.env` + `S3_BUCKET=data-mover-nas S3_BUCKET_TYPE=nas`），
    源端与目的端都可用（≤ 5 GiB、不续传、括号式读回，P7 §14.2 N1–N7）；真机矩阵 `nas_matrix.sh`。不写参数照旧失败（诊断提示补参数）。
    - 删对象后空目录会留下，清理要按目录后序逐个 DELETE `<dir>/`（非空目录的 DELETE 回 403）。
  - **ONTAP CopyObject 不带 `Content-Length` → 411 MissingContentLength**（对象桶与 NAS 桶都是）：`994828c` 起所有拷贝请求都带
    `Content-Length: 0`（legacy 与 role），ONTAP staged / versioning 矩阵原生行全部通过。CopyObjectResult 里的 `ETag` 不带引号（DXN 同）。
  - 已知行为：对象桶列举是 UTF-8 字节序（重删 / 压缩扫描前中后都是，11,101 个 key 实测）；**NAS 桶平铺列举是目录遍历序**（`/` 最小，
    NetApp KB CONTAP-675913），带 delimiter 逐层有序；CommonPrefix 计入 max-keys；满页后跟一个空末页；不回显 `Delimiter`；
    **带 `delimiter=/` 的 ListObjectVersions 可能只给 `NextKeyMarker` 不给 `NextVersionIdMarker`，下一页静默跳过该 key 余下的版本**
    （P7 设计现存问题 10 / F4）；versionId = base64(纳秒.v1.2|6.秒)，同毫秒也严格有序；NAS 桶不支持 ListObjectVersions。
  - 撤销：清空桶 → 删三个桶 → 删卷 `fg_oss_1790405106`、`fg_oss_1790405136`、`dm_s3_nas` → 删 S3 用户（UUID 在 `lab-environments.md` §7）。

### 2.2 DXN-1（S3，Ceph RGW Octopus 15.2.13，MagnaScale 定制）

- S3 `http://10.131.7.201:8184`（HTTPS 8182 自签），三个 RGW + keepalived。SSH（storadmin，uid 0）只读查看。
- 我们的 RGW 用户 `data-mover-test`（上限 5 个桶），桶 `data-mover-test`（**永不开版本**）。建桶必须带 LocationConstraint
  `magnascale:tos_placement`。**用户 2026-09-26 长期批准建临时桶**（用完删光：版本、标记、未完成上传，再删桶；检查建桶返回 200）。
- 别人的桶（约 75 个，含门禁桶 `lisa_auto/test-agent-s3-bucket-*`）不碰。
- 已知差异（详见 `.claude/docs/storage-s3.md`「DXN」）：UploadPartCopy 必须带 `Content-Length: 0`（否则 411）；版本桶里 CopyObject 不回
  `x-amz-version-id`；legal hold 下普通 DELETE 也 403；Object Lock 不自动开版本；重试已完成的 Complete 回 500；SSE-KMS 要 key id；
  3 个网关各自打时间戳（同 key 并发写入 `LastModified` 会倒挂）；只有 null 版本的 key 重开版本后写入再普通 DELETE 会丢掉 null 版本；
  PUT ≤ 5 GiB、part ≥ 5 MiB、DeleteObjects ≤ 1000 key 且要 Content-MD5。
- 早期实测中，含特殊字符的源键曾触发 UploadPartCopy 的 `InvalidArgument`。公开的 DXN `Namespace::rename` 对普通对象也返回 `Unsupported`。
  实验室直接调用内部 `rename_with_limits` 验证 20 MiB 普通对象的分片复制和删源，
  源键和目标键均含空格、`%`、`?`、`#` 和中文，成功后复查内容和源对象删除结果。目录标记目标由客户端拒绝，源对象保留。
- DXN-1 也有 NFS 导出（`jay_nfs` 等，v3 / v4.0 可挂），**未批准写入**。

### 2.3 DXN-2（NAS，10.128.136.211）

- **2026-10-28 当前状态：NFS 恢复可访问，导出已变化**。只读 `list_exports` 当前返回 `/caohui`、`/nfs`；旧 `/nfv3_v4` 的 v4.0 挂载返回 `NOENT`。
  用户本轮批准创建并保留专用测试路径，已在 `/nfs/data-mover-test/integrity-plan/` 建立隔离目录。
  运行 `nightly-plan-20261028-113021` 的 7 项检查通过：播种两侧、path / observed 默认 plan 比较、xattr 请求、ACL 读取比较、自动 mode 差异检测。
  当前该导出的 GETACL 可用，xattr 报 `Unsupported`；本轮未验证 SETACL。未修改导出、服务或设备配置。
  该运行子目录与两份 8 KiB 夹具经用户授权保留，可供复测。旧 profile 在更新前不要直接复用。
- **2026-10-28 NFSv3 POSIX ACL 探测**：DXN-1、DXN-2 均注册 `nfs_acl` v3（100227，2052）。两端原生 v3 挂载后，命名 access ACL 与 default ACL 的 `setfacl` 都返回 `EOPNOTSUPP`。
  DXN-2 抓包确认 GETACL 成功但测试文件 ACL count 为 0，SETACL 的服务端状态为 `10004 (NOTSUPP)`。`getfacl` 显示的三个基本条目来自 mode，不能据此认定扩展 POSIX ACL 可读写。
  DXN-2 夹具保留在 `/nfs/data-mover-test/integrity-plan/posix-v3-20261028/`；未改服务或导出配置。
- **2026-10-12 历史故障记录**。用户确认底层 ThinkFS 文件系统故障，并要求先完成代码验收、
  不再尝试该环境。原生 `nfs-tfs.service` 与 v3 / v4 导出已经配置，不能根据通用 Linux exports 或 Kubernetes
  清单判断设备没有 NFS。当前全部 MDS down、无 active IOA，NFS 没有 2049 监听 / mountd 注册；本轮 NFS 矩阵未验证。
  调查未修改任何配置，也未启动、停止或重启服务。下列可挂载与用例结果属于此前的历史记录；恢复测试需另行安排。
- NFS 导出 `/nfv3`（只 v3）、`/nfv3_v4`（v3 + v4.0）、`/share1`、`/along_nfs`，都是别人的；另开着 SMB（445）与 Web（80/443）。
- **历史写入范围 `/nfv3_v4/data-mover-test/`**（用户 2026-09-26 批准，现已不存在）。旧环境文件把导出写成 `/nfv3_v4:/data-mover-test`，
  URL 根就落在子目录里，`nfs_opt_dir` 之类的写操作不会越界。v3 与 v4.0 都从 WSL 用 `noresvport=true` 可挂。
- 用法：`set -a; . .claude/skills/e2e-nfs/dxn-v3/.env; set +a; python3 .claude/skills/e2e-nfs/scripts/run.py`（进程环境覆盖 skill 的 `.env`），v4.0 换 `dxn-v40`。
- 没有 `.snapshot`（v3 / v4.0 LOOKUP 都 `NOENT`）。能建名叫 `.snapshot` 的真目录，READDIRPLUS 给它完整属性与句柄，
  role 遍历在 v3 / v4.0 上都照常列出并下钻（P7 C7b 真机验过，建在我们子目录下、验完删除）。

### 2.4 PVE 实验室（10.131.9.x，宿主 10.131.9.20）

- 看 VM：`qm guest exec <id>`（101 / 401 / 402 无 guest agent，510–514 禁 exec）。VM 只收公钥 SSH。
- **Linux nfsd（2026-10-28 复测）**：VM 103 / 104（`10.131.9.12` / `.13`）均导出 `/srv/nfs/v3`、`/srv/nfs/v4`，内核启用 `+3 +4 +4.1 -4.2`，RPC `100227 v3` 可用。两台的 NFSv3 命名 POSIX ACL、default ACL 及重挂读回均通过；VM 103 配置 `manage-gids=y`，跨服务器测试不能假设其采用客户端补充组。与 ONTAP 的限定文件正例及目录继承反例见 [实测报告](../../docs/reports/2026-10-28-linux-nfs-acl-validation.md)。本次夹具保留在导出内 `data-mover-test/integrity-plan/` 下的独立运行目录。
- **MinIO**（VM 102 容器 `milvus-minio`，RELEASE.2023-03-20）`http://10.131.9.11:9000`：桶 `data-mover-test`；**`a-bucket` 是 Milvus 数据，绝不写**；
  `data-mover-test` 不开版本，临时版本桶可建（用完删光）。已知：ListMultipartUploads 只按精确 key；不支持条件 PUT；
  DeleteObjects 要 Content-MD5；upload id 列举里是裸 uuid；最新已是删除标记时再 DELETE 不新建标记；stale upload 24 h 过期。
- **RustFS**（VM 103 / 104 / 105，单节点单盘，均 1.0.0，旧二进制 `/usr/local/bin/rustfs-<旧版>.bak`）：S3 API 绑业务网 `10.10.1.12-14:9000`（WSL 不通），
  **控制台端口 `10.131.9.12-14:9001` 在管理网上也提供完整 S3 API**（WSL 可直连）。数据可丢弃（用户 2026-09-26）。
  - 测试环境：VM 105 `http://10.131.9.14:9001`，IAM 用户 `data-mover-test`（`s3:*` 仅 `data-mover-test` 与 `data-mover-*` 桶，可建临时桶），`e2e-s3/rustfs/.env`。
  - 已知：ListObjectVersions 每页先全部 DeleteMarker 再全部 Version（不交错 → 历史标 `Inferred`，P7 现存问题 11）；支持条件 PUT（412）；
    ListMultipartUploads 支持前缀；DeleteObjects / legal hold 不要 Content-MD5；建锁桶自动开版本；`GET ?partNumber=N` 不回 parts-count；
    **暂停版本的桶里 PUT 不回 `x-amz-version-id: null`**（HEAD 回；MinIO 两者都回）—— `958a3f9` 起连接时是 Suspended 就按 `"null"` 记，
    指针按 `?versionId=null` 删，不再留 null 删除标记；
    admin API `/rustfs/admin/v3/*` 明文 JSON。升级 / 下载：VM 访问 GitHub 约 90 KB/s，大文件在 WSL 下载后经 PVE 临时 HTTP 中转。
- **HDFS**（Kerberos，`HDFS.LOCAL`）：NameNode 10.131.9.30（VM 301），DataNode 10.131.9.31/32，namenode2 10.131.9.33（VM 304）。keytab 与主机名映射
  只在 **runner = VM 102**：快照 tarball → MinIO 临时 key → VM 里下载 → `su - github-runner` 用 setsid nohup 构建运行 → 清理。
  环境：`LAB_HDFS_CONFIG_DIR=/var/lib/data-mover-lab/hadoop`、keytab `/var/lib/data-mover-lab/terrasync-runner.keytab`
  （`hdfs/terrasync-runner@HDFS.LOCAL`）、`KRB5_CONFIG=/var/lib/data-mover-lab/krb5.conf`。（2026-09-27 起用户取消逐次批准：动 HDFS 直接跑真机验证即可，仍只写运行根并清理。）
  已知：NameNode 按**有符号字节序**排名字；列举文件回文件自身；缺目录 `FileNotFound`。
  - 2026-10-12 已修复实验室 hosts / HA 故障：NN 自身名字不能优先落到 `127.0.1.1`，否则 RPC 只绑 loopback；
    DN1 / DN2 的自身名字保留 `10.10.1.31` / `.32` 数据网映射，ZooKeeper peer listener 也依赖正确解析。
  - **Kerberos canonical 名必须是 FQDN**：四个 HDFS 节点的 JournalNode 地址 `10.131.9.30`、`10.10.1.31`、
    `10.10.1.32` 对应 hosts 行均须 FQDN 在短名前；短名优先会使客户端预期 `hdfs/短名@REALM`，与服务端
    `hdfs/FQDN@REALM` 不符。修复只重排既有 aliases，不更改 keytab、Hadoop 配置或数据目录。
    本轮 `2486d34` 的 4 项 architecture + 3 项 native P7 真机用例通过，隔离根清理后只读确认为 `FileNotFound`。
    两 NN 的 systemd active/running 仅表示进程正常；认证 HA 状态为 nn1 active / nn2 standby，ZK 一 leader、二 follower。
    逐项恢复与验收见 P7 §14.4；不能只凭 2181 可连接就认定 ZooKeeper quorum 正常。


### 2.5 StorageGRID 11.5.0

- S3 `http://10.131.7.236:10443`（端口像 HTTPS，实为明文 HTTP），`e2e-s3/storagegrid/.env`；管理（Grid Manager API v3）`https://10.131.7.236`（root，凭据在 lab 文件）。
- **我们的独立租户 `data-mover-test`**（2026-09-26 用户批准建，account id 76970436579964471308，配额 100 GB，S3 能力；租户 root 凭据在 lab 文件，
  S3 密钥只在 `.env`）：桶 `data-mover-test`（无版本）、`data-mover-test-ver`（开版本）；租户内可建临时 `data-mover-*` 桶，用完删光。
  其他 7 个租户（xuyh、shenxm、zy1、c1、ccma、zhangpeng、shenxm1）与旧 `storage-bucket1` 都是别人的，不碰。
- 已知：**CreateBucket 必须带 `Content-Length: 0`**（否则 411）；ListMultipartUploads 带前缀可用；最新已是删除标记时再 DELETE 每次新建标记（不合并）；ListObjectVersions 拒绝空的 `version-id-marker`（400）；
  版本顺序实测（原始 XML 交错、同毫秒并列）见 P7 设计 §10.2.1。
- 撤销：清空并删除两个桶（及残留临时桶）→ Grid Manager 删除租户 `data-mover-test`。

## 3. 跑测试的机器

| 机器 | 用途 | 说明 |
|---|---|---|
| WSL（本机） | 默认；`make ci`、绝大多数 e2e | 经 NAT 出去：ONTAP NFSv3 不行；访问 GitHub 约 690 KB/s |
| 10.131.9.10（VM 101，ubuntu-24c） | ONTAP NFSv3；能到 RustFS 业务网 10.10.1.x | root；glibc 2.39，**WSL 编的二进制直接跑**；工作目录 `/root/dm-test/`（用完清理）；自带 rustc 1.95 旧，别在上面编 |
| node1（10.131.5.223） | 大树 / 性能（m1-source 53M） | RHEL9、glibc 2.34、32 核、200G 口 `ens1f0np0` = 192.168.131.126/24（2026-09-26 恢复）；**已无 gcc**，WSL 编 + glibc234 shim；上不了 GitHub；有他人登录，跑重负载前确认 |
| runner VM 102（10.131.9.11） | HDFS 真机（无需逐次批准） | 与 MinIO 同一 VM；只经 PVE `qm guest exec` 进入 |
| PVE 宿主 10.131.9.20 | 管 VM、临时文件中转 | 别在宿主上跑负载 |

### 3.3 openfs（m1-source / m1-target）

- `nfs://10.131.5.221/m1-source:/<子目录>?uid=0&gid=0&noresvport=true`（v3，无 mount_rootonly 问题）；node1 走 200G 直连 `192.168.131.214`。
- m1-source：均匀 20 叉 5 层，3,368,421 目录 / 53,368,420 条，性能基线见 memory `m1-source-nfs-lab` 与 P7 设计 §12.7。
- SMB `smb://10.131.5.221/m1-source`：guest 空密码 legacy 与 role-based 都登不上（客户端问题，待查）。

## 3.4 扫描续扫矩阵（P7 C11）

`.claude/skills/_shared/traversal_resume.sh`：同一次遍历先完整跑一遍，再“取消 → 从最终检查点续扫”循环到完成
（`MODE=kill` 为 SIGKILL + 周期检查点，模拟崩溃），比对并集与完整运行的条目集合，报重复条数与检查点大小。
环境变量同各 backend 的例子（`NFS_REAL_URL` / `CIFS_REAL_*` / `S3_LISTING_URL`）；只读遍历，不写。HDFS 走
`tests/hdfs_architecture_contract.rs` 的 `architecture_traversal_resumes_after_cancel`（runner VM 102，运行根内播种、测后删除）。

## 4. 通用规则

- 每个测试命令都包 `timeout`（用户规则）。
- 凭据只经 `-K <(printf 'user = "%s:%s"\n' ...)` / 0600 临时文件传给 curl，不打印、不进 commit、不进 memory。
- 杀测试进程按 comm 名（`ps -eo pid,etime,comm | awk '$3 ~ /^data_mover-/{print $1}' | xargs -r kill`），**不用 `pkill -f` 带自己命令行里的模式**。
- 临时桶 / 目录：带 `data-mover-` 前缀与时间戳，结束时删光并确认；删不掉的在报告里列出。
- 不改共享设备的全局设置（ONTAP SVM 选项、DXN 配置、node1 网络除非用户要求）。
- 各功能要求的矩阵（例如 P7 的 S3 五套、NFS 五种）写在各自的设计文档里，引用本文件的环境名。
