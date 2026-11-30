-- XFlow 执行状态 Schema (MySQL 8.0+)
--
-- 工作流执行持久化所需表。
-- 使用 WithMySQL(dsn) 或 WithStore(s) 前需先创建这些表。
--
-- 时间列约定：所有 DATETIME(3) 存的是 UTC 墙钟。Go 驱动在 DSN 不带 loc= 时按
-- UTC 写入（带 loc= 则按该时区写入，并要求读写两侧一致），它与服务器/会话的
-- time_zone 无关。因此查询里不得用依赖会话时区的函数（UNIX_TIMESTAMP(col)、
-- FROM_UNIXTIME、NOW()、CURDATE() 等）去解释这些列；窗口边界和分桶锚点一律以 Go
-- time 绑定参数，分桶用 TIMESTAMPDIFF(SECOND, ?, created_at) 这类纯日期时间算术。
-- 下方各列的 DEFAULT / ON UPDATE CURRENT_TIMESTAMP(3) 由服务器按会话时区取值，
-- 只有写入未显式带时间时才生效；GORM 模型的 autoCreateTime/autoUpdateTime 在 Go
-- 侧给出时间并经驱动按 UTC 写入，所以常规写入路径不依赖它们。

-- 工作流执行记录
--
-- namespace 是服务端签发的隔离域，也是列举接口的唯一必需作用域。它 NOT NULL
-- DEFAULT '' 而不是 NULL：MySQL 没有 ADD COLUMN IF NOT EXISTS，这一列只能靠下方
-- 的 INFORMATION_SCHEMA 守卫补齐，而该守卫只能加一个带缺省值的列；已存在的历史
-- 行因此读回为空串。'' 表示"未归属"（unattributed）——本次迁移之前写入的所有
-- 执行行都是这个状态，它们的 namespace 从未持久化过、无法从任何现存列推导出来
-- （backend.WorkflowRegistry 是 Redis KV，与 SQL 执行行没有任何可 join 的关系，
-- 而且 workflow 可以被删除）。store.ListExecutions 对空 namespace 直接 fail
-- closed，所以未归属行对任何 tenant 都不可见：宁可少列，绝不错列。
-- 归属只能由写入侧从请求上下文补齐（namespace.FromContext），或在离线对账窗口内
-- 由运维显式迁移；两者都不在本文件范围内。详见 store/execution.go 的说明。
CREATE TABLE IF NOT EXISTS xflow_executions (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    execution_id VARCHAR(64)  NOT NULL              COMMENT '执行唯一标识 (exec-<hex>)',
    namespace    VARCHAR(64)  NOT NULL DEFAULT ''    COMMENT '服务端签发的隔离域；空串表示本列新增前写入的未归属行，对任何 namespace 查询均不可见（fail-closed）',
    workflow_id  VARCHAR(64)  NOT NULL DEFAULT ''    COMMENT '执行所属工作流的服务端 id（提交时由 definition 写入）；空串表示本列新增前写入或提交未携带 definition 的未归属行，对任何 workflow_id 过滤均不可见（fail-closed）',
    workflow_name VARCHAR(255) NOT NULL DEFAULT ''   COMMENT '工作流名称，用于查询过滤',
    parent_execution_id VARCHAR(64) NOT NULL DEFAULT '' COMMENT '父执行 ID（rerun 来源或 subworkflow 父执行）；空串 = 根执行',
    parent_node  VARCHAR(255) NOT NULL DEFAULT ''    COMMENT 'subworkflow 子执行对应的父执行节点名；空串 = 非子工作流',
    rerun_from   VARCHAR(255) NOT NULL DEFAULT ''    COMMENT 'rerun 起始节点名；空串 = 非 rerun',
    workflow_def JSON         NOT NULL              COMMENT '完整 WorkflowDef JSON',
    params       JSON                               COMMENT '提交时的输入参数 JSON',
    patched_nodes JSON NULL                         COMMENT '受控 Patch-and-Resume 提供的祖先节点名 JSON 数组；NULL = 非补丁 rerun',
    runtime      JSON                               COMMENT '提交时的运行时上下文 JSON',
    trace_id     VARCHAR(64)  NOT NULL DEFAULT ''   COMMENT '提交时指定的 Trace ID',
    span_id      VARCHAR(32)  NOT NULL DEFAULT ''   COMMENT '提交时指定的 Span ID',
    status       VARCHAR(20)  NOT NULL DEFAULT 'pending' COMMENT '生命周期状态',
    error_msg    TEXT                               COMMENT '失败时的错误信息',
    trigger_kind VARCHAR(32)  NOT NULL DEFAULT ''   COMMENT '服务端推导的触发来源（api/rerun/subworkflow/timer/cron/webhook/kafka/redis）；空串 = 未知（本列新增前的历史行）',
    node_total   INT          NOT NULL DEFAULT 0    COMMENT '创建时图包含的节点数，用于列表行渲染节点进度；0 = 未知（历史行或无图的种子）',
    finished_at  DATETIME(3)  NULL                  COMMENT '首次进入终态的时间，write-once；NULL = 尚未结束或本列新增前的历史行',
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE INDEX uk_execution_id (execution_id),
    INDEX idx_namespace_created_at (namespace, created_at),
    INDEX idx_namespace_parent_created (namespace, parent_execution_id, created_at),
    INDEX idx_namespace_workflow_id_created_at (namespace, workflow_id, created_at),
    INDEX idx_namespace_created_status (namespace, created_at, status, workflow_id),
    INDEX idx_status (status),
    INDEX idx_workflow_name (workflow_name),
    INDEX idx_created_at (created_at),
    INDEX idx_updated_at (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 节点执行状态
CREATE TABLE IF NOT EXISTS xflow_nodes (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    execution_id VARCHAR(64)  NOT NULL              COMMENT '所属执行 ID',
    node_name    VARCHAR(255) NOT NULL              COMMENT '工作流内的节点名称',
    node_type    VARCHAR(255) NOT NULL DEFAULT ''   COMMENT '处理器类型 (如 xflow.http)',
    status       VARCHAR(20)  NOT NULL DEFAULT 'pending' COMMENT '节点生命周期状态',
    lease_id     VARCHAR(96)  NOT NULL DEFAULT ''   COMMENT '当前任务租约 ID',
    lease_token  VARCHAR(96)  NOT NULL DEFAULT ''   COMMENT '当前任务租约 fencing token',
    attempt      INT          NOT NULL DEFAULT 0    COMMENT '节点执行尝试次数',
    output       JSON                               COMMENT '节点输出数据 JSON',
    port         VARCHAR(50)  NOT NULL DEFAULT ''   COMMENT '活跃输出端口 (main/error/timeout)',
    signal_name  VARCHAR(255) NOT NULL DEFAULT ''   COMMENT '挂起节点等待的信号名称',
    signal_config JSON                              COMMENT '多信号等待配置 JSON',
    timeout_at   DATETIME(3)                        COMMENT '挂起超时截止时间',
    started_at   DATETIME(3)    NULL                COMMENT '首次发放租约的时间；NULL = 从未开始（跳过/种子节点或本列新增前的历史行）',
    finished_at  DATETIME(3)    NULL                COMMENT '首次进入终态的时间；NULL = 尚未结束（或本列新增前的历史行）',
    error_kind   VARCHAR(32)   NOT NULL DEFAULT ''  COMMENT '失败分类（transient/permanent/business/error_port）；空串 = 未分类（或本列新增前的历史行）',
    error_code   VARCHAR(128)  NOT NULL DEFAULT ''  COMMENT '稳定机器可读错误码；空串 = 未分类',
    retryable    TINYINT(1)    NULL                 COMMENT '是否可重试：1/0 为已分类结论；NULL = 未分类（与显式不可重试区分）',
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE INDEX uk_execution_id_node_name (execution_id, node_name),
    INDEX idx_status_timeout_at (status, timeout_at),
    INDEX idx_status_node_type (status, node_type),
    INDEX idx_created_at (created_at),
    INDEX idx_updated_at (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 信号投递记录
CREATE TABLE IF NOT EXISTS xflow_signals (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    execution_id VARCHAR(64)     NOT NULL              COMMENT '目标执行 ID',
    signal_name  VARCHAR(255)    NOT NULL              COMMENT '信号名称',
    payload      JSON            NOT NULL              COMMENT '信号数据 JSON',
    status       VARCHAR(16)     NOT NULL DEFAULT 'active' COMMENT '信号状态: active/consumed/revoked',
    created_at   DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at   DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE INDEX uk_execution_id_signal_name (execution_id, signal_name),
    INDEX idx_execution_status (execution_id, status),
    INDEX idx_created_at (created_at),
    INDEX idx_updated_at (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- supply 内容快照（namespace 内具名、可变、带版本）
-- content 是平台不解释的字节；它不是 secret，禁止存放凭证。
-- content 使用 LONGTEXT 而非 blob：下游 schema 审核拒绝 blob 类型。应用层将
-- 字节 base64 编码；utf8mb4_bin 是强制的，以保持 base64 的大小写敏感性。
-- revision 每次写入 +1（即使内容未变）用于写侧 CAS；content_hash 供读侧比较。
CREATE TABLE IF NOT EXISTS xflow_supplies (
    id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    namespace     VARCHAR(64)     NOT NULL              COMMENT '租户/命名空间，服务端注入',
    name          VARCHAR(255)    NOT NULL              COMMENT 'supply 节点名，namespace 内唯一',
    content       LONGTEXT        COLLATE utf8mb4_bin NOT NULL COMMENT '不透明内容字节的 base64 编码',
    content_type  VARCHAR(128)    NOT NULL DEFAULT ''   COMMENT '建议性 MIME，平台不据此解析',
    revision      BIGINT UNSIGNED NOT NULL DEFAULT 0    COMMENT '单调递增，写侧 CAS',
    content_hash  VARCHAR(80)     NOT NULL DEFAULT ''   COMMENT 'sha256:<hex>，读侧比较',
    updated_by    VARCHAR(255)    NOT NULL DEFAULT ''   COMMENT '写入方 principal',
    last_fetch_at DATETIME(3)     NULL                  COMMENT '最近一次成功采集（pull 模式）',
    last_error    VARCHAR(512)    NOT NULL DEFAULT ''   COMMENT '最近一次采集失败原因',
    created_at    DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at    DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE INDEX uk_ns_name (namespace, name),
    INDEX idx_updated_at (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 调度覆盖层（#9）：运营者对某个 trigger 节点的运行时覆盖，不改工作流定义。
-- 五个可覆盖字段（expression/timezone/misfire/overlap/paused）全部 NULLable，
-- NULL =「未覆盖，跟随定义」。这与「覆盖成空值」是两回事：前者在定义变更时跟着
-- 走，后者把值钉住。DELETE .../override（恢复 DSL 原值）的语义就建立在这个区分上，
-- 所以这一列集不能用 NOT NULL DEFAULT '' 表达。
-- revision 每次写入 +1（即使内容未变）用于写侧 CAS（If-Match）；updated_by 是
-- 审计之外的第二处记录，权限判定永远来自调用方 scope，不来自这一列。
-- 没有外键：工作流删除时的级联由应用层显式调用（store.ScheduleOverrideStore
-- 的 DeleteScheduleOverridesForWorkflow），与其余表一样不做 DB 级联。
CREATE TABLE IF NOT EXISTS xflow_schedule_overrides (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    namespace   VARCHAR(64)     NOT NULL              COMMENT '租户/命名空间，服务端注入',
    workflow_id VARCHAR(64)     NOT NULL              COMMENT '工作流 id，namespace 内唯一性由 registry 保证',
    node        VARCHAR(255)    NOT NULL              COMMENT 'trigger 节点名（入口单元 id）',
    expression  VARCHAR(255)    NULL                  COMMENT 'cron 表达式覆盖；NULL 表示未覆盖',
    timezone    VARCHAR(64)     NULL                  COMMENT 'IANA 时区覆盖；NULL 表示未覆盖',
    misfire     VARCHAR(32)     NULL                  COMMENT 'misfire 策略覆盖；NULL 表示未覆盖',
    overlap     VARCHAR(32)     NULL                  COMMENT 'overlap 策略覆盖；NULL 表示未覆盖',
    paused      TINYINT(1)      NULL                  COMMENT '暂停覆盖；NULL 表示未覆盖',
    revision    BIGINT UNSIGNED NOT NULL DEFAULT 0    COMMENT '单调递增，写侧 CAS',
    updated_by  VARCHAR(255)    NOT NULL DEFAULT ''   COMMENT '写入方 principal',
    created_at  DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at  DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE INDEX uk_schedule_override (namespace, workflow_id, node)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 工作流草稿（ADR-D4）：编排型 Agent 提交的待审定义。
-- status 的合法值是 pending_review / approved / rejected / published，转移方向
-- 是单向的：pending_review -> approved|rejected，approved -> published。任何其他
-- 转移都必须以状态冲突拒绝（store.ErrWorkflowDraftConflict），不能静默覆盖。
-- definition 是提交时的 WorkflowDef JSON；validation_report 是提交时校验结果的
-- 证据，二者都只由 API 层解释，存储层不解析其结构。
-- draft_id 全局唯一：它是客户端可见的资源标识，生成方是服务端，重复插入即冲突。
CREATE TABLE IF NOT EXISTS xflow_workflow_drafts (
    id                BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    draft_id          VARCHAR(64)     NOT NULL              COMMENT '草稿唯一标识（服务端生成）',
    namespace         VARCHAR(64)     NOT NULL DEFAULT ''   COMMENT '租户/命名空间，服务端注入',
    workflow_id       VARCHAR(64)     NOT NULL              COMMENT '草稿拟发布到的工作流 id',
    status            VARCHAR(24)     NOT NULL DEFAULT 'pending_review' COMMENT 'pending_review / approved / rejected / published',
    definition        JSON            NOT NULL              COMMENT '提交时的 WorkflowDef JSON',
    editor_metadata   JSON            NULL                  COMMENT '编辑器元数据 JSON',
    validation_report JSON            NULL                  COMMENT '提交时校验结果 JSON',
    author            VARCHAR(255)    NOT NULL DEFAULT ''   COMMENT '提交方 principal',
    comment           TEXT            NULL                  COMMENT '提交说明',
    reviewer          VARCHAR(255)    NOT NULL DEFAULT ''   COMMENT '审批方 principal',
    review_comment    TEXT            NULL                  COMMENT '审批意见',
    reviewed_at       DATETIME(3)     NULL                  COMMENT '审批决定时间',
    published_version VARCHAR(64)     NOT NULL DEFAULT ''   COMMENT '发布后的版本标签',
    published_at      DATETIME(3)     NULL                  COMMENT '发布时间',
    created_at        DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at        DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE INDEX uk_draft_id (draft_id),
    INDEX idx_ns_wf_created (namespace, workflow_id, created_at),
    INDEX idx_ns_status_created (namespace, status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 字节层：全局按内容寻址，不可变，跨 namespace 去重
-- content 使用 LONGTEXT 而非 blob：下游 schema 审核拒绝 blob 类型。应用层将
-- 字节 base64 编码；utf8mb4_bin 是强制的，以保持 base64 的大小写敏感性。
CREATE TABLE IF NOT EXISTS xflow_artifact_blobs (
    content_hash VARCHAR(80)     NOT NULL              COMMENT 'sha256:<hex>，全局去重键',
    content      LONGTEXT        COLLATE utf8mb4_bin NOT NULL COMMENT '资源原始字节的 base64 编码；平台不解释',
    size_bytes   BIGINT UNSIGNED NOT NULL              COMMENT '字节数，取回后校验完整性',
    chunk_count  INT             NOT NULL DEFAULT 0    COMMENT '0 = 内联行（字节在 content）；N>0 = 分块行（字节在 xflow_artifact_chunks 的 seq 0..N-1，content 为空）；分块写入时本行最后插入，是提交点',
    created_at   DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '首次上传时间',
    PRIMARY KEY (content_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 大产物分块（native 产物，最大 512 MiB，每块原始 4 MiB）。
-- 与 blobs 一样用 LONGTEXT + utf8mb4_bin 存 base64。每块 base64 后约 5.6 MiB，
-- max_allowed_packet 需不小于 32 MiB。读取时逐块 SELECT，不一次取全部分块。
-- 没有外键：分块先于 blobs 行写入，失败的上传会留下无 blobs 行的孤儿分块，
-- 它们不可见，同 digest 重试时被幂等覆盖；本库没有自动回收。
CREATE TABLE IF NOT EXISTS xflow_artifact_chunks (
    content_hash VARCHAR(80)     NOT NULL              COMMENT '所属 blob 的 sha256:<hex>',
    seq          INT             NOT NULL              COMMENT '分块序号，从 0 起连续',
    content      LONGTEXT        COLLATE utf8mb4_bin NOT NULL COMMENT '本块原始字节的 base64 编码',
    size_bytes   BIGINT UNSIGNED NOT NULL              COMMENT '本块原始字节数，取回后校验',
    PRIMARY KEY (content_hash, seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 迁移：xflow_artifact_blobs.chunk_count 对已存在的旧表补列。CREATE TABLE IF NOT
-- EXISTS 对已存在的表是空操作，MySQL 又没有 ADD COLUMN IF NOT EXISTS，所以用
-- INFORMATION_SCHEMA 守卫，重复执行安全。旧行读回为 0（内联行），行为不变。
DROP PROCEDURE IF EXISTS xflow_add_artifact_chunk_count;
DELIMITER $$
CREATE PROCEDURE xflow_add_artifact_chunk_count()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_artifact_blobs'
          AND COLUMN_NAME = 'chunk_count'
    ) THEN
        ALTER TABLE xflow_artifact_blobs
            ADD COLUMN chunk_count INT NOT NULL DEFAULT 0 COMMENT '0 = 内联行（字节在 content）；N>0 = 分块行（字节在 xflow_artifact_chunks 的 seq 0..N-1，content 为空）；分块写入时本行最后插入，是提交点' AFTER size_bytes;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_artifact_chunk_count();
DROP PROCEDURE IF EXISTS xflow_add_artifact_chunk_count;

-- 身份层：租户内具名版本 → 字节的引用。本表同时即引用索引。
CREATE TABLE IF NOT EXISTS xflow_artifacts (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    namespace    VARCHAR(64)     NOT NULL              COMMENT '租户，参与唯一键与取回鉴权',
    filename     VARCHAR(255)    NOT NULL              COMMENT '仅基名，不含目录；见 §10',
    version      VARCHAR(64)     NOT NULL              COMMENT '版本号；缺省 sha256-<前12位>',
    content_hash VARCHAR(80)     NOT NULL              COMMENT '指向 blobs；绑定一经建立不可变',
    content_type VARCHAR(128)    NOT NULL DEFAULT ''   COMMENT '建议性 MIME；空则由 filename 后缀推断',
    kind         VARCHAR(16)     NOT NULL DEFAULT ''   COMMENT '产物种类：native 表示已校验的 ELF 二进制，空为普通产物；由服务端上传校验写入',
    arch         VARCHAR(16)     NOT NULL DEFAULT ''   COMMENT 'kind=native 时的 GOARCH 风格架构（amd64 / arm64），工作流准入时据此生成 arch.<GOARCH> 路由要求',
    created_at   DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE INDEX uk_identity (namespace, filename, version),
    INDEX idx_content_hash (content_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 迁移：xflow_artifacts.kind / arch 对已存在的旧表补列（做法同 chunk_count）。
-- 旧行读回为空串，即「非 native」，行为不变。
DROP PROCEDURE IF EXISTS xflow_add_artifact_kind_arch;
DELIMITER $$
CREATE PROCEDURE xflow_add_artifact_kind_arch()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_artifacts'
          AND COLUMN_NAME = 'kind'
    ) THEN
        ALTER TABLE xflow_artifacts
            ADD COLUMN kind VARCHAR(16) NOT NULL DEFAULT '' COMMENT '产物种类：native 表示已校验的 ELF 二进制，空为普通产物；由服务端上传校验写入' AFTER content_type,
            ADD COLUMN arch VARCHAR(16) NOT NULL DEFAULT '' COMMENT 'kind=native 时的 GOARCH 风格架构（amd64 / arm64），工作流准入时据此生成 arch.<GOARCH> 路由要求' AFTER kind;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_artifact_kind_arch();
DROP PROCEDURE IF EXISTS xflow_add_artifact_kind_arch;

-- Blob 生命周期元数据（不参与调度，只被 GC 与写者读写）。
-- namespace 与 digest 必须逐字节比较：表的默认排序是大小写不敏感的，会把
-- "Tenant" 与 "tenant" 折成同一行，让两个租户共用一条对象记录、一组 link
-- 和一把 GC 围栏。digest 是未压缩字节的 sha256 小写 hex。
-- generation 是围栏凭据：GC 领取（state=deleting）后写者若把对象救活，
-- generation 必须递增，先前领到的凭据随即失效。
-- 没有引用计数列：link 只能靠 expire_at 清扫，没有可靠的「执行清理」事件，
-- 计数必然漂移。
-- 时间列一律由 Go 侧 UTC 时间绑定写入，所以这里不写 DEFAULT CURRENT_TIMESTAMP。
CREATE TABLE IF NOT EXISTS xflow_blob_objects (
    namespace    VARCHAR(64)  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL COMMENT '租户，逐字节比较',
    digest       CHAR(64)     CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL COMMENT '未压缩字节的 sha256 小写 hex',
    size_bytes   BIGINT       NOT NULL              COMMENT '未压缩字节数，等于 Ref.Size',
    stored_bytes BIGINT       NOT NULL              COMMENT '落盘字节数（压缩后），第二个写者必须读回这一列而不是记自己的值',
    codec        VARCHAR(16)  NOT NULL DEFAULT ''   COMMENT '压缩编码：zstd 或空串；读取只信字节里的帧头',
    generation   BIGINT       NOT NULL              COMMENT '围栏凭据，救活对象时递增',
    state        VARCHAR(16)  NOT NULL              COMMENT '生命周期：live 或 deleting',
    last_ref_at  DATETIME(3)  NOT NULL              COMMENT '最近一次写入或 link 的 UTC 时间；早于宽限期才可作为候选',
    PRIMARY KEY (namespace, digest),
    INDEX idx_blob_object_last_ref (last_ref_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 执行对 blob 的引用，带过期时间。expire_at 必须大于执行保留期 + 宽限期。
-- idx_blob_link_object (namespace, digest, expire_at) 让「本对象还有没有未过期
-- link」在索引内判定；idx_blob_link_expire 供清扫扫描。
CREATE TABLE IF NOT EXISTS xflow_blob_links (
    namespace  VARCHAR(64)  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL COMMENT '租户，逐字节比较',
    exec_id    VARCHAR(64)  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL COMMENT '持有引用的执行',
    digest     CHAR(64)     CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL COMMENT '指向的对象',
    expire_at  DATETIME(3)  NOT NULL              COMMENT '过期时间（UTC）；过期后不再保护字节',
    PRIMARY KEY (namespace, exec_id, digest),
    INDEX idx_blob_link_expire (expire_at),
    INDEX idx_blob_link_object (namespace, digest, expire_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 注册码。明文永不落库，只存 sha256 的 32 字节原文（不是 hex）。
-- code_hash 必须是 BINARY(32)：任何会截断或补齐的列类型都会让此后每一次
-- 查找都对不上，而且是静默对不上。
CREATE TABLE IF NOT EXISTS xflow_registration_codes (
    id                 VARCHAR(64)  NOT NULL              COMMENT '注册码 ID',
    code_hash          BINARY(32)   NOT NULL              COMMENT 'sha256(明文)，原始 32 字节，非 hex',
    allowed_namespaces TEXT                                COMMENT '允许的 namespace JSON 数组；"*" 表示不限',
    allowed_node_types TEXT                                COMMENT '允许的节点类型 JSON 数组；"*" 表示不限',
    owner_namespace    VARCHAR(64)  NOT NULL DEFAULT ''    COMMENT '铸造该注册码的主体所属 namespace；空串表示此列新增前写入的行，仅持有对应 _global scope 的主体可见（fail-closed 读法）',
    revoked            TINYINT(1)   NOT NULL DEFAULT 0    COMMENT '是否已吊销',
    created_at         DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    expires_at         DATETIME(3)  NULL                   COMMENT '注册码失效时间，NULL 表示永不过期。与 revoked 相互独立：吊销是运维动作，过期是铸造时定下的期限',
    max_uses           INT          NOT NULL DEFAULT 0     COMMENT '该码最多可注册多少个 runner；0 表示不限。与 expires_at 各自约束一枚泄漏码爆炸半径的一个维度（能用多久 / 能造多少），设一个不约束另一个',
    use_count          INT          NOT NULL DEFAULT 0     COMMENT '已注册的 runner 数。只由 enroll 前的条件 UPDATE 推进，查询路径绝不写它',
    pool_id            VARCHAR(64)  NOT NULL DEFAULT ''    COMMENT '绑定的 runner pool；空串表示 legacy pool-less code',
    PRIMARY KEY (id),
    UNIQUE INDEX uk_code_hash (code_hash),
    INDEX idx_registration_code_pool (pool_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 每一次 enroll 尝试，成功与失败都记。reason 是服务端理由，故意不回给调用方，
-- 这张表是它唯一的落脚处；不记失败，暴力破解就在服务端完全不可见。
CREATE TABLE IF NOT EXISTS xflow_enroll_audit (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    code_id    VARCHAR(64)     NOT NULL DEFAULT ''  COMMENT '关联的注册码 ID；未解析出码时为空',
    success    TINYINT(1)      NOT NULL              COMMENT '本次尝试是否成功',
    reason     VARCHAR(255)    NOT NULL DEFAULT ''  COMMENT '服务端拒绝理由，绝不回传调用方',
    runner_id  VARCHAR(128)    NOT NULL DEFAULT ''  COMMENT '签发成功时的 runner ID',
    source_ip  VARCHAR(64)     NOT NULL DEFAULT ''  COMMENT '来源 IP，限流按此分桶',
    at         DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_enroll_audit_code (code_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- enroll 签发出的 runner 身份。与注册码各自独立吊销：吊销一张泄漏的码，
-- 不应该把靠它上线的每个 runner 一起打掉。
-- id_prefix 对应 RunnerPolicy 的第四个字段；enroll 今天从不写非空值，但列
-- 必须存在，否则将来注册码一旦带上 id_prefix 上限，本表会静默丢弃它。
CREATE TABLE IF NOT EXISTS xflow_issued_identities (
    runner_id        VARCHAR(128) NOT NULL              COMMENT 'enroll 生成的 runner ID',
    token_hash       BINARY(32)   NOT NULL              COMMENT 'sha256(token)，原始 32 字节，非 hex',
    id_prefix        VARCHAR(64)  NOT NULL DEFAULT ''  COMMENT 'RunnerPolicy.IDPrefix；enroll 今天恒为空',
    scope_name       VARCHAR(255) NULL                    COMMENT 'RunnerPolicy.Name；历史 NULL 行读取时从 runner_id 派生',
    scope_namespaces TEXT                                COMMENT '签发时确定的 namespace 范围 JSON 数组',
    scope_node_types TEXT                                COMMENT '签发时确定的节点类型范围 JSON 数组',
    code_id          VARCHAR(64)  NOT NULL DEFAULT ''  COMMENT '签发所用的注册码 ID',
    owner_namespace  VARCHAR(64)  NOT NULL DEFAULT ''  COMMENT '签发时快照的归属 namespace；空串表示该字段存在之前写入的历史行，仅 *_global 可见',
    pool_id          VARCHAR(64)  NOT NULL DEFAULT ''  COMMENT '所属 runner pool；空串表示 legacy identity',
    issued_at        DATETIME(3)  NULL                  COMMENT '签发时间；契约测试允许零值，故列可空，语义同 last_fetch_at',
    expires_at       DATETIME(3)  NULL                  COMMENT '身份失效时间，NULL 表示永不过期',
    revoked_at       DATETIME(3)  NULL                  COMMENT '身份被吊销的时间，NULL 表示未吊销',
    credential_generation BIGINT NOT NULL DEFAULT 0      COMMENT 'token 代次；0 是历史行，读取时按 1',
    previous_token_hash BINARY(32) NULL                  COMMENT '上一代 token 的 sha256；NULL 表示无上一代',
    previous_token_valid_until DATETIME(3) NULL          COMMENT '上一代 token 宽限截止时间；NULL 表示不接受',
    PRIMARY KEY (runner_id),
    INDEX idx_issued_identity_code (code_id),
    INDEX idx_issued_identity_pool (pool_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Runner pool 定义，以及按 (pool_id, system_id) 幂等映射到稳定 runner ID 的实例。
CREATE TABLE IF NOT EXISTS xflow_runner_pools (
    id                   VARCHAR(64)  NOT NULL,
    name                 VARCHAR(255) NOT NULL,
    owner_kind           VARCHAR(16)  NOT NULL,
    owner_namespace      VARCHAR(64)  NOT NULL DEFAULT '',
    allowed_namespaces   TEXT         NULL,
    allowed_node_types   TEXT         NULL,
    labels               TEXT         NULL,
    max_instances        INT          NOT NULL DEFAULT 0,
    inherit_namespaces   TINYINT(1)   NOT NULL DEFAULT 0,
    paused               TINYINT(1)   NOT NULL DEFAULT 0,
    created_at           DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    deleted_at           DATETIME(3)  NULL,
    PRIMARY KEY (id),
    INDEX idx_runner_pool_owner (owner_kind, owner_namespace),
    INDEX idx_runner_pool_deleted (deleted_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS xflow_runner_instances (
    pool_id          VARCHAR(64)  NOT NULL,
    system_id        VARCHAR(255) NOT NULL,
    runner_id        VARCHAR(128) NOT NULL,
    instance_uid     VARCHAR(255) NOT NULL DEFAULT '',
    state            VARCHAR(16)  NOT NULL,
    created_at       DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    last_enrolled_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    state_changed_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE INDEX uk_runner_instance_pool_system (pool_id, system_id),
    UNIQUE INDEX uk_runner_instance_runner (runner_id),
    INDEX idx_runner_instance_pool_state (pool_id, state)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 授权 / 变更审计事件（append-only，不可变）
-- B3 durable audit sink 的权威 reconcile 目标。仅记录身份、操作、资源 ID、
-- 决策、原因、outcome、trace 关联；绝不含 token/payload/凭证等敏感字段。
CREATE TABLE IF NOT EXISTS xflow_audit_events (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    request_id   VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT ''  COMMENT '请求关联 ID（不可信为身份）',
    principal    VARCHAR(255) NOT NULL DEFAULT ''  COMMENT '服务端注入的主体',
    namespace    VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT ''  COMMENT '租户',
    operation    VARCHAR(64)  NOT NULL DEFAULT ''  COMMENT '操作词汇 (workflow.create 等)',
    resource     VARCHAR(255) NOT NULL DEFAULT ''  COMMENT '资源描述',
    workflow_id  VARCHAR(255) NOT NULL DEFAULT ''  COMMENT '工作流 ID',
    execution_id VARCHAR(64)  NOT NULL DEFAULT ''  COMMENT '执行 ID',
    decision     VARCHAR(16)  NOT NULL DEFAULT ''  COMMENT 'allow/deny',
    reason       VARCHAR(128) NOT NULL DEFAULT ''  COMMENT '拒绝原因码（非自由文本）',
    outcome      VARCHAR(32)  NOT NULL DEFAULT ''  COMMENT 'admitted/denied/reconciled',
    trace_id     VARCHAR(64)  NOT NULL DEFAULT ''  COMMENT 'OTel trace 关联',
    ts           DATETIME(3)  NOT NULL              COMMENT '事件时间戳',
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    -- T4: receipt-correlation fields populated only by the dead-letter receipt
    -- projector (and T9's outcome-phase worker). Admission/outcome rows leave
    -- them empty. receipt_audit_id is the Redis receipt's audit_id and the
    -- projector's idempotency key.
    -- T9: phase discriminator. Each audit row belongs to exactly one
    -- immutable phase: 'admission' (the pre-handler fail-closed admission
    -- audit), 'outcome' (the post-handler reconciled/failed outcome, whether
    -- written inline by the authz wrapper or by the crash-safe reconcile
    -- worker), or 'receipt' (the T4 dead-letter replay receipt projection).
    -- Admission/outcome rows for the same RequestID are joinable on
    -- (namespace, request_id); the phase column lets the reconcile worker's
    -- pending scan index "admitted but no outcome" efficiently and makes the
    -- append-only one-row-per-phase contract explicit.
    phase            VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT '' COMMENT '事件阶段 admission/outcome/receipt',
    -- Resource version number (the revision supply wrote); never the content
    -- itself. Also back-filled onto pre-existing tables by the guarded
    -- ALTER below (xflow_add_audit_revision_column) — that guard stays for
    -- upgraded deployments; this literal column is what a fresh CREATE TABLE
    -- gets immediately, keeping it visible to the schema-pairing test's
    -- CREATE-TABLE-body parser instead of only appearing after a later ALTER.
    revision         BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '资源版本号（supply 写入后的 revision）；绝不记内容',
    -- Application-owned nullable idempotency key. Historical rows remain
    -- NULL; only newly written eligible outcome rows receive a key.
    phase_key        VARCHAR(320) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL DEFAULT NULL COMMENT '应用写入的 outcome 幂等键；历史行可为 NULL',
    node_id         VARCHAR(255) NOT NULL DEFAULT ''  COMMENT 'receipt 关联：节点名',
    activation_id   VARCHAR(64)  NOT NULL DEFAULT ''  COMMENT 'receipt 关联：activation',
    entry_id        VARCHAR(255) NOT NULL DEFAULT ''  COMMENT 'receipt 关联：dead-letter entry',
    receipt_audit_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'receipt 关联：Redis receipt audit_id（幂等键）',
    INDEX idx_principal (principal),
    INDEX idx_operation (operation),
    INDEX idx_execution_id (execution_id),
    INDEX idx_outcome (outcome),
    INDEX idx_ts (ts),
    INDEX idx_receipt_audit_id (receipt_audit_id),
    INDEX idx_namespace_request_phase (namespace, request_id, phase),
    -- MySQL permits multiple NULLs in a UNIQUE index, so historical rows can
    -- remain unkeyed while application-written outcome keys stay unique.
    UNIQUE INDEX uk_phase_key (phase_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- T4 receipt-correlation columns are additive. CREATE TABLE IF NOT EXISTS is a
-- no-op when the table already exists (e.g. an upgraded deployment), so these
-- ALTERs back-fill the columns on pre-existing tables. They are idempotent via
-- an INFORMATION_SCHEMA guard so re-applying the schema is always safe; MySQL
-- (unlike MariaDB) has no ADD COLUMN IF NOT EXISTS, so the guard is required.
DROP PROCEDURE IF EXISTS xflow_add_receipt_audit_columns;
DELIMITER $$
CREATE PROCEDURE xflow_add_receipt_audit_columns()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_audit_events'
          AND COLUMN_NAME = 'node_id'
    ) THEN
        ALTER TABLE xflow_audit_events
            ADD COLUMN node_id          VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'receipt 关联：节点名' AFTER trace_id,
            ADD COLUMN activation_id    VARCHAR(64)  NOT NULL DEFAULT '' COMMENT 'receipt 关联：activation' AFTER node_id,
            ADD COLUMN entry_id          VARCHAR(255) NOT NULL DEFAULT '' COMMENT 'receipt 关联：dead-letter entry' AFTER activation_id,
            ADD COLUMN receipt_audit_id  VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'receipt 关联：Redis receipt audit_id（幂等键）' AFTER entry_id,
            ADD INDEX idx_receipt_audit_id (receipt_audit_id);
    END IF;
END$$
DELIMITER ;
CALL xflow_add_receipt_audit_columns();
DROP PROCEDURE IF EXISTS xflow_add_receipt_audit_columns;

-- T9 audit-phase migration.
--
-- BREAKING / OFFLINE MIGRATION: stop every audit writer before applying this
-- block, apply the complete schema, deploy the new binary everywhere, and only
-- then restart writers. Old and new audit writers must never run concurrently;
-- mixed-version operation is unsupported. The migration preserves every audit
-- row and fails closed rather than deleting, truncating, or silently rewriting
-- conflicting idempotency keys.
--
-- CREATE TABLE IF NOT EXISTS is a no-op for upgraded deployments, so every
-- column and index has its own INFORMATION_SCHEMA guard. Ordering is
-- intentional: a legacy generated phase_key can depend on tenant_id and must be
-- replaced before tenant_id is renamed or dropped. Historical outcome groups
-- are then backfilled with the exact application hash on one canonical row.

DROP PROCEDURE IF EXISTS xflow_ensure_audit_phase;
DELIMITER $$
CREATE PROCEDURE xflow_ensure_audit_phase()
BEGIN
    DECLARE v_exists INT DEFAULT 0;
    DECLARE v_data_type VARCHAR(64) DEFAULT '';
    DECLARE v_length BIGINT DEFAULT 0;
    DECLARE v_nullable VARCHAR(3) DEFAULT '';
    DECLARE v_default VARCHAR(64) DEFAULT NULL;
    DECLARE v_collation VARCHAR(64) DEFAULT '';

    SELECT COUNT(*) INTO v_exists
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND COLUMN_NAME = 'phase';

    IF v_exists = 0 THEN
        ALTER TABLE xflow_audit_events
            ADD COLUMN phase VARCHAR(16)
                CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                NOT NULL DEFAULT ''
                COMMENT '事件阶段 admission/outcome/receipt' AFTER outcome;
    ELSE
        UPDATE xflow_audit_events SET phase = '' WHERE phase IS NULL;

        SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE,
               COLUMN_DEFAULT, COALESCE(COLLATION_NAME, '')
          INTO v_data_type, v_length, v_nullable, v_default, v_collation
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_audit_events'
          AND COLUMN_NAME = 'phase';

        IF v_data_type <> 'varchar'
           OR v_length <> 16
           OR v_nullable <> 'NO'
           OR NOT (v_default <=> '')
           OR v_collation <> 'utf8mb4_0900_bin' THEN
            ALTER TABLE xflow_audit_events
                MODIFY COLUMN phase VARCHAR(16)
                    CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                    NOT NULL DEFAULT ''
                    COMMENT '事件阶段 admission/outcome/receipt';
        END IF;
    END IF;
END$$
DELIMITER ;
CALL xflow_ensure_audit_phase();
DROP PROCEDURE IF EXISTS xflow_ensure_audit_phase;

-- Assert before any legacy generated column/index can be removed. Dynamic SQL
-- lets the guard run on intermediate schemas where phase_key does not exist yet.
DROP PROCEDURE IF EXISTS xflow_assert_audit_phase_keys_unique;
DELIMITER $$
CREATE PROCEDURE xflow_assert_audit_phase_keys_unique()
BEGIN
    DECLARE v_exists INT DEFAULT 0;

    SELECT COUNT(*) INTO v_exists
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND COLUMN_NAME = 'phase_key';

    IF v_exists = 1 THEN
        SET @xflow_duplicate_phase_keys = 0;
        SET @xflow_duplicate_phase_key_sql =
            'SELECT COUNT(*) INTO @xflow_duplicate_phase_keys FROM (SELECT phase_key FROM xflow_audit_events WHERE phase_key IS NOT NULL GROUP BY phase_key HAVING COUNT(*) > 1) AS duplicate_keys';
        PREPARE xflow_duplicate_phase_key_stmt FROM @xflow_duplicate_phase_key_sql;
        EXECUTE xflow_duplicate_phase_key_stmt;
        DEALLOCATE PREPARE xflow_duplicate_phase_key_stmt;

        IF @xflow_duplicate_phase_keys > 0 THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'xflow_audit_events contains duplicate non-NULL phase_key values';
        END IF;

        SET @xflow_duplicate_phase_keys = NULL;
        SET @xflow_duplicate_phase_key_sql = NULL;
    END IF;
END$$
DELIMITER ;
CALL xflow_assert_audit_phase_keys_unique();
DROP PROCEDURE IF EXISTS xflow_assert_audit_phase_keys_unique;

DROP PROCEDURE IF EXISTS xflow_ensure_audit_phase_key;
DELIMITER $$
CREATE PROCEDURE xflow_ensure_audit_phase_key()
BEGIN
    DECLARE v_exists INT DEFAULT 0;
    DECLARE v_data_type VARCHAR(64) DEFAULT '';
    DECLARE v_length BIGINT DEFAULT 0;
    DECLARE v_nullable VARCHAR(3) DEFAULT '';
    DECLARE v_default VARCHAR(320) DEFAULT NULL;
    DECLARE v_extra VARCHAR(255) DEFAULT '';
    DECLARE v_collation VARCHAR(64) DEFAULT '';

    SELECT COUNT(*) INTO v_exists
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND COLUMN_NAME = 'phase_key';

    IF v_exists = 0 THEN
        ALTER TABLE xflow_audit_events
            ADD COLUMN phase_key VARCHAR(320)
                CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                NULL DEFAULT NULL
                COMMENT '应用写入的 outcome 幂等键；历史行可为 NULL' AFTER phase;
    ELSE
        SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE,
               COLUMN_DEFAULT, EXTRA, COALESCE(COLLATION_NAME, '')
          INTO v_data_type, v_length, v_nullable, v_default, v_extra, v_collation
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_audit_events'
          AND COLUMN_NAME = 'phase_key';

        IF UPPER(v_extra) LIKE '%GENERATED%' THEN
            -- The generated expression is not audit data. Its values disappear
            -- with the expression, then the canonical backfill below recreates
            -- one application-compatible key per exact historical identity.
            IF EXISTS (
                SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS
                WHERE TABLE_SCHEMA = DATABASE()
                  AND TABLE_NAME = 'xflow_audit_events'
                  AND INDEX_NAME = 'uk_phase_key'
            ) THEN
                ALTER TABLE xflow_audit_events DROP INDEX uk_phase_key;
            END IF;

            ALTER TABLE xflow_audit_events DROP COLUMN phase_key;
            ALTER TABLE xflow_audit_events
                ADD COLUMN phase_key VARCHAR(320)
                    CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                    NULL DEFAULT NULL
                    COMMENT '应用写入的 outcome 幂等键；历史行可为 NULL' AFTER phase;
        ELSEIF v_data_type <> 'varchar'
            OR v_length <> 320
            OR v_nullable <> 'YES'
            OR v_default IS NOT NULL
            OR v_collation <> 'utf8mb4_0900_bin' THEN
            -- Preserve every ordinary-column key. Unsafe narrowing or invalid
            -- values make ALTER fail closed instead of clearing data.
            ALTER TABLE xflow_audit_events
                MODIFY COLUMN phase_key VARCHAR(320)
                    CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                    NULL DEFAULT NULL
                    COMMENT '应用写入的 outcome 幂等键；历史行可为 NULL';
        END IF;
    END IF;
END$$
DELIMITER ;
CALL xflow_ensure_audit_phase_key();
DROP PROCEDURE IF EXISTS xflow_ensure_audit_phase_key;

-- Remove the obsolete name independently. It can survive an earlier column
-- rename even though its indexed column has already become namespace.
DROP PROCEDURE IF EXISTS xflow_drop_legacy_audit_phase_index;
DELIMITER $$
CREATE PROCEDURE xflow_drop_legacy_audit_phase_index()
BEGIN
    IF EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_audit_events'
          AND INDEX_NAME = 'idx_tenant_request_phase'
    ) THEN
        ALTER TABLE xflow_audit_events DROP INDEX idx_tenant_request_phase;
    END IF;
END$$
DELIMITER ;
CALL xflow_drop_legacy_audit_phase_index();
DROP PROCEDURE IF EXISTS xflow_drop_legacy_audit_phase_index;

DROP PROCEDURE IF EXISTS xflow_canonicalize_audit_identity;
DELIMITER $$
CREATE PROCEDURE xflow_canonicalize_audit_identity()
BEGIN
    DECLARE v_has_tenant INT DEFAULT 0;
    DECLARE v_has_namespace INT DEFAULT 0;
    DECLARE v_has_request INT DEFAULT 0;
    DECLARE v_data_type VARCHAR(64) DEFAULT '';
    DECLARE v_length BIGINT DEFAULT 0;
    DECLARE v_nullable VARCHAR(3) DEFAULT '';
    DECLARE v_default VARCHAR(512) DEFAULT NULL;
    DECLARE v_collation VARCHAR(64) DEFAULT '';

    SELECT COUNT(*) INTO v_has_tenant
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND COLUMN_NAME = 'tenant_id';

    SELECT COUNT(*) INTO v_has_namespace
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND COLUMN_NAME = 'namespace';

    IF v_has_tenant = 1 AND v_has_namespace = 0 THEN
        ALTER TABLE xflow_audit_events RENAME COLUMN tenant_id TO namespace;
    ELSEIF v_has_tenant = 1 AND v_has_namespace = 1 THEN
        -- Dynamic SQL keeps tenant_id references out of executions where the
        -- legacy column no longer exists. CAST(... AS BINARY) plus byte length
        -- prevents case, accent, or trailing-space equivalence from merging
        -- distinct identities.
        SET @xflow_namespace_conflicts = 0;
        SET @xflow_namespace_sql =
            'SELECT COUNT(*) INTO @xflow_namespace_conflicts FROM xflow_audit_events WHERE OCTET_LENGTH(namespace) > 0 AND OCTET_LENGTH(tenant_id) > 0 AND CAST(namespace AS BINARY) <> CAST(tenant_id AS BINARY)';
        PREPARE xflow_namespace_stmt FROM @xflow_namespace_sql;
        EXECUTE xflow_namespace_stmt;
        DEALLOCATE PREPARE xflow_namespace_stmt;

        IF @xflow_namespace_conflicts > 0 THEN
            SIGNAL SQLSTATE '45000'
                SET MESSAGE_TEXT = 'xflow_audit_events tenant_id/namespace conflict';
        END IF;

        SET @xflow_namespace_sql =
            'UPDATE xflow_audit_events SET namespace = tenant_id WHERE (namespace IS NULL OR OCTET_LENGTH(namespace) = 0) AND tenant_id IS NOT NULL';
        PREPARE xflow_namespace_stmt FROM @xflow_namespace_sql;
        EXECUTE xflow_namespace_stmt;
        DEALLOCATE PREPARE xflow_namespace_stmt;

        ALTER TABLE xflow_audit_events DROP COLUMN tenant_id;
    ELSEIF v_has_tenant = 0 AND v_has_namespace = 0 THEN
        ALTER TABLE xflow_audit_events
            ADD COLUMN namespace VARCHAR(128)
                CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                NOT NULL DEFAULT '' COMMENT '租户' AFTER principal;
    END IF;

    UPDATE xflow_audit_events SET namespace = '' WHERE namespace IS NULL;

    SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE,
           COLUMN_DEFAULT, COALESCE(COLLATION_NAME, '')
      INTO v_data_type, v_length, v_nullable, v_default, v_collation
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND COLUMN_NAME = 'namespace';

    IF v_data_type <> 'varchar'
       OR v_length <> 128
       OR v_nullable <> 'NO'
       OR NOT (v_default <=> '')
       OR v_collation <> 'utf8mb4_0900_bin' THEN
        ALTER TABLE xflow_audit_events
            MODIFY COLUMN namespace VARCHAR(128)
                CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                NOT NULL DEFAULT '' COMMENT '租户';
    END IF;

    SELECT COUNT(*) INTO v_has_request
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND COLUMN_NAME = 'request_id';

    IF v_has_request = 0 THEN
        ALTER TABLE xflow_audit_events
            ADD COLUMN request_id VARCHAR(128)
                CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                NOT NULL DEFAULT ''
                COMMENT '请求关联 ID（不可信为身份）' AFTER id;
    ELSE
        UPDATE xflow_audit_events SET request_id = '' WHERE request_id IS NULL;

        SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE,
               COLUMN_DEFAULT, COALESCE(COLLATION_NAME, '')
          INTO v_data_type, v_length, v_nullable, v_default, v_collation
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_audit_events'
          AND COLUMN_NAME = 'request_id';

        IF v_data_type <> 'varchar'
           OR v_length <> 128
           OR v_nullable <> 'NO'
           OR NOT (v_default <=> '')
           OR v_collation <> 'utf8mb4_0900_bin' THEN
            ALTER TABLE xflow_audit_events
                MODIFY COLUMN request_id VARCHAR(128)
                    CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin
                    NOT NULL DEFAULT ''
                    COMMENT '请求关联 ID（不可信为身份）';
        END IF;
    END IF;

    SET @xflow_namespace_sql = NULL;
    SET @xflow_namespace_conflicts = NULL;
END$$
DELIMITER ;
CALL xflow_canonicalize_audit_identity();
DROP PROCEDURE IF EXISTS xflow_canonicalize_audit_identity;

-- Backfill exactly one canonical row (MIN(id)) for each byte-exact historical
-- outcome identity that has no existing key. This byte stream is identical to
-- auditPhaseKey in store/sqlstore/audit_repo.go:
--   domain "xflow:audit-phase-key:v1\\0";
--   uint64 big-endian byte length + raw bytes for namespace, request_id,
--   and literal "outcome"; SHA-256 encoded as lowercase hexadecimal.
DROP PROCEDURE IF EXISTS xflow_backfill_audit_phase_keys;
DELIMITER $$
CREATE PROCEDURE xflow_backfill_audit_phase_keys()
BEGIN
    DECLARE v_candidate_duplicates BIGINT DEFAULT 0;
    DECLARE v_existing_conflicts BIGINT DEFAULT 0;

    DROP TEMPORARY TABLE IF EXISTS xflow_audit_phase_backfill;
    CREATE TEMPORARY TABLE xflow_audit_phase_backfill (
        id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
        phase_key VARCHAR(64) NOT NULL
    ) ENGINE=InnoDB;

    INSERT INTO xflow_audit_phase_backfill (id, phase_key)
    SELECT canonical.id,
           LOWER(SHA2(CONCAT(
               UNHEX('78666c6f773a61756469742d70686173652d6b65793a763100'),
               UNHEX(LPAD(HEX(OCTET_LENGTH(CAST(canonical.namespace AS BINARY))), 16, '0')),
               CAST(canonical.namespace AS BINARY),
               UNHEX(LPAD(HEX(OCTET_LENGTH(CAST(canonical.request_id AS BINARY))), 16, '0')),
               CAST(canonical.request_id AS BINARY),
               UNHEX('0000000000000007'),
               CAST('outcome' AS BINARY)
           ), 256))
    FROM xflow_audit_events AS canonical
    INNER JOIN (
        SELECT MIN(id) AS id
        FROM xflow_audit_events
        WHERE phase = 'outcome'
          AND OCTET_LENGTH(namespace) > 0
          AND OCTET_LENGTH(request_id) > 0
        GROUP BY CAST(namespace AS BINARY), CAST(request_id AS BINARY)
        HAVING COUNT(phase_key) = 0
    ) AS identity ON identity.id = canonical.id;

    SELECT COUNT(*) INTO v_candidate_duplicates
    FROM (
        SELECT phase_key
        FROM xflow_audit_phase_backfill
        GROUP BY phase_key
        HAVING COUNT(*) > 1
    ) AS duplicate_candidates;

    SELECT COUNT(*) INTO v_existing_conflicts
    FROM xflow_audit_phase_backfill AS candidate
    INNER JOIN xflow_audit_events AS existing
        ON existing.phase_key = candidate.phase_key;

    IF v_candidate_duplicates > 0 OR v_existing_conflicts > 0 THEN
        SIGNAL SQLSTATE '45000'
            SET MESSAGE_TEXT = 'xflow audit phase-key backfill conflicts with an existing key';
    END IF;

    UPDATE xflow_audit_events AS target
    INNER JOIN xflow_audit_phase_backfill AS candidate
        ON candidate.id = target.id
    SET target.phase_key = candidate.phase_key
    WHERE target.phase_key IS NULL;

    DROP TEMPORARY TABLE xflow_audit_phase_backfill;
END$$
DELIMITER ;
CALL xflow_backfill_audit_phase_keys();
DROP PROCEDURE IF EXISTS xflow_backfill_audit_phase_keys;

DROP PROCEDURE IF EXISTS xflow_ensure_audit_join_index;
DELIMITER $$
CREATE PROCEDURE xflow_ensure_audit_join_index()
BEGIN
    DECLARE v_parts INT DEFAULT 0;
    DECLARE v_non_unique INT DEFAULT 1;
    DECLARE v_columns TEXT DEFAULT '';
    DECLARE v_prefix_parts INT DEFAULT 0;
    DECLARE v_index_type VARCHAR(32) DEFAULT '';
    DECLARE v_visible VARCHAR(3) DEFAULT '';

    SELECT COUNT(*), COALESCE(MIN(NON_UNIQUE), 1),
           COALESCE(GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX), ''),
           COALESCE(SUM(SUB_PART IS NOT NULL), 0),
           COALESCE(MIN(INDEX_TYPE), ''), COALESCE(MIN(IS_VISIBLE), '')
      INTO v_parts, v_non_unique, v_columns, v_prefix_parts,
           v_index_type, v_visible
    FROM INFORMATION_SCHEMA.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND INDEX_NAME = 'idx_namespace_request_phase';

    IF v_parts > 0
       AND (v_parts <> 3 OR v_non_unique <> 1
            OR v_columns <> 'namespace,request_id,phase'
            OR v_prefix_parts <> 0 OR v_index_type <> 'BTREE'
            OR v_visible <> 'YES') THEN
        ALTER TABLE xflow_audit_events DROP INDEX idx_namespace_request_phase;
        SET v_parts = 0;
    END IF;

    IF v_parts = 0 THEN
        ALTER TABLE xflow_audit_events
            ADD INDEX idx_namespace_request_phase
                (namespace, request_id, phase) USING BTREE;
    END IF;
END$$
DELIMITER ;
CALL xflow_ensure_audit_join_index();
DROP PROCEDURE IF EXISTS xflow_ensure_audit_join_index;

DROP PROCEDURE IF EXISTS xflow_ensure_audit_phase_key_index;
DELIMITER $$
CREATE PROCEDURE xflow_ensure_audit_phase_key_index()
BEGIN
    DECLARE v_parts INT DEFAULT 0;
    DECLARE v_non_unique INT DEFAULT 1;
    DECLARE v_columns TEXT DEFAULT '';
    DECLARE v_prefix_parts INT DEFAULT 0;
    DECLARE v_index_type VARCHAR(32) DEFAULT '';
    DECLARE v_visible VARCHAR(3) DEFAULT '';
    DECLARE v_duplicate_keys BIGINT DEFAULT 0;

    -- Detect corruption before either dropping a malformed named index or
    -- creating the unique index. Never erase keys to make DDL succeed.
    SELECT COUNT(*) INTO v_duplicate_keys
    FROM (
        SELECT phase_key
        FROM xflow_audit_events
        WHERE phase_key IS NOT NULL
        GROUP BY phase_key
        HAVING COUNT(*) > 1
    ) AS duplicate_keys;

    IF v_duplicate_keys > 0 THEN
        SIGNAL SQLSTATE '45000'
            SET MESSAGE_TEXT = 'xflow_audit_events contains duplicate non-NULL phase_key values';
    END IF;

    SELECT COUNT(*), COALESCE(MIN(NON_UNIQUE), 1),
           COALESCE(GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX), ''),
           COALESCE(SUM(SUB_PART IS NOT NULL), 0),
           COALESCE(MIN(INDEX_TYPE), ''), COALESCE(MIN(IS_VISIBLE), '')
      INTO v_parts, v_non_unique, v_columns, v_prefix_parts,
           v_index_type, v_visible
    FROM INFORMATION_SCHEMA.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'xflow_audit_events'
      AND INDEX_NAME = 'uk_phase_key';

    IF v_parts > 0
       AND (v_parts <> 1 OR v_non_unique <> 0
            OR v_columns <> 'phase_key' OR v_prefix_parts <> 0
            OR v_index_type <> 'BTREE' OR v_visible <> 'YES') THEN
        ALTER TABLE xflow_audit_events DROP INDEX uk_phase_key;
        SET v_parts = 0;
    END IF;

    IF v_parts = 0 THEN
        ALTER TABLE xflow_audit_events
            ADD UNIQUE INDEX uk_phase_key (phase_key) USING BTREE;
    END IF;
END$$
DELIMITER ;
CALL xflow_ensure_audit_phase_key_index();
DROP PROCEDURE IF EXISTS xflow_ensure_audit_phase_key_index;

-- supply 版本溯源列。CREATE TABLE IF NOT EXISTS 对已存在的表是 no-op，
-- 故用 INFORMATION_SCHEMA 守卫补列（MySQL 无 ADD COLUMN IF NOT EXISTS）。
-- 只记版本号，绝不记内容。
DROP PROCEDURE IF EXISTS xflow_add_audit_revision_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_audit_revision_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_audit_events'
          AND COLUMN_NAME = 'revision'
    ) THEN
        ALTER TABLE xflow_audit_events
            ADD COLUMN revision BIGINT UNSIGNED NOT NULL DEFAULT 0
                COMMENT '资源版本号（supply 写入后的 revision）；绝不记内容' AFTER phase;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_audit_revision_column();
DROP PROCEDURE IF EXISTS xflow_add_audit_revision_column;

-- 注册码归属列。CREATE TABLE IF NOT EXISTS 对已存在的表是 no-op，
-- 故用 INFORMATION_SCHEMA 守卫补列（MySQL 无 ADD COLUMN IF NOT EXISTS）。
-- 缺了它，老部署的越权过滤在运行期直接报 SQL 错误，且没有任何红色信号。
DROP PROCEDURE IF EXISTS xflow_add_registration_code_owner_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_registration_code_owner_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_registration_codes'
          AND COLUMN_NAME = 'owner_namespace'
    ) THEN
        ALTER TABLE xflow_registration_codes
            ADD COLUMN owner_namespace VARCHAR(64) NOT NULL DEFAULT ''
                COMMENT '铸造该注册码的主体所属 namespace；空串表示此列新增前写入的行，仅持有对应 _global scope 的主体可见（fail-closed 读法）' AFTER allowed_node_types;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_registration_code_owner_column();
DROP PROCEDURE IF EXISTS xflow_add_registration_code_owner_column;

-- 已签发身份的过期/吊销列。CREATE TABLE IF NOT EXISTS 对已存在的表是 no-op，
-- 故用 INFORMATION_SCHEMA 守卫补列（MySQL 无 ADD COLUMN IF NOT EXISTS）。
-- 两列各自独立守卫：任意中间态（比如两列分批合入）都必须能收敛，而不是
-- 一个 IF 守两条 ADD COLUMN 导致中间态直接 ALTER 失败并中断整个脚本。
DROP PROCEDURE IF EXISTS xflow_add_issued_identity_expires_at_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_issued_identity_expires_at_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND COLUMN_NAME = 'expires_at'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD COLUMN expires_at DATETIME(3) NULL
                COMMENT '身份失效时间，NULL 表示永不过期' AFTER issued_at;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_issued_identity_expires_at_column();
DROP PROCEDURE IF EXISTS xflow_add_issued_identity_expires_at_column;

DROP PROCEDURE IF EXISTS xflow_add_issued_identity_revoked_at_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_issued_identity_revoked_at_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND COLUMN_NAME = 'revoked_at'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD COLUMN revoked_at DATETIME(3) NULL
                COMMENT '身份被吊销的时间，NULL 表示未吊销' AFTER expires_at;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_issued_identity_revoked_at_column();
DROP PROCEDURE IF EXISTS xflow_add_issued_identity_revoked_at_column;

-- 已签发身份的归属列。缺了它，吊销端点的越权过滤（WHERE owner_namespace = ?）
-- 在老部署上直接报 SQL 错误；而在补上之前，任何持有吊销 scope 的主体都能吊销
-- 其它租户的 runner。历史行留空串，按 fail-closed 读法只有 *_global 可见。
DROP PROCEDURE IF EXISTS xflow_add_issued_identity_owner_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_issued_identity_owner_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND COLUMN_NAME = 'owner_namespace'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD COLUMN owner_namespace VARCHAR(64) NOT NULL DEFAULT ''
                COMMENT '签发时快照的归属 namespace；空串表示该字段存在之前写入的历史行，仅 *_global 可见' AFTER code_id;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_issued_identity_owner_column();
DROP PROCEDURE IF EXISTS xflow_add_issued_identity_owner_column;


-- 注册码的过期列。缺了它，老部署上 ResolveByPlaintext 读取 expires_at 会直接
-- 报 SQL 错误。历史行留 NULL，读作「永不过期」——这是刻意的：升级本身不得让
-- 任何已发出去的注册码失效，那会是一次全面的 enroll 停机。
DROP PROCEDURE IF EXISTS xflow_add_registration_code_expires_at_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_registration_code_expires_at_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_registration_codes'
          AND COLUMN_NAME = 'expires_at'
    ) THEN
        ALTER TABLE xflow_registration_codes
            ADD COLUMN expires_at DATETIME(3) NULL
                COMMENT '注册码失效时间，NULL 表示永不过期' AFTER created_at;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_registration_code_expires_at_column();
DROP PROCEDURE IF EXISTS xflow_add_registration_code_expires_at_column;


-- 注册码的使用次数上限与已用计数。缺了它们，老部署上 enroll 的条件 UPDATE 会
-- 直接报 SQL 错误。两列都 NOT NULL DEFAULT 0，历史行因此读作「不限次数」——与
-- 它们此前的实际行为逐字一致。升级不得凭空给已发出去的码套上一个上限。
DROP PROCEDURE IF EXISTS xflow_add_registration_code_use_columns;
DELIMITER $$
CREATE PROCEDURE xflow_add_registration_code_use_columns()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_registration_codes'
          AND COLUMN_NAME = 'max_uses'
    ) THEN
        ALTER TABLE xflow_registration_codes
            ADD COLUMN max_uses INT NOT NULL DEFAULT 0
                COMMENT '该码最多可注册多少个 runner；0 表示不限' AFTER expires_at;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_registration_codes'
          AND COLUMN_NAME = 'use_count'
    ) THEN
        ALTER TABLE xflow_registration_codes
            ADD COLUMN use_count INT NOT NULL DEFAULT 0
                COMMENT '已注册的 runner 数' AFTER max_uses;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_registration_code_use_columns();
DROP PROCEDURE IF EXISTS xflow_add_registration_code_use_columns;


-- 执行记录的 namespace 列与列举索引。CREATE TABLE IF NOT EXISTS 对已存在的表是
-- no-op，故用 INFORMATION_SCHEMA 守卫补列（MySQL 无 ADD COLUMN IF NOT EXISTS）。
--
-- 这一列是纯 ADD COLUMN：NOT NULL DEFAULT '' 是常量缺省，不是数据转换，MySQL 8
-- 对它可以走 INSTANT DDL，历史行不需要重写。不要在这一步给历史行"猜"一个
-- namespace —— 执行行里没有任何列能推导出它，猜错的代价是把 A 租户的执行列表
-- 里塞进 B 租户的行。历史行保持 ''，即"未归属"，store.ListExecutions 对空
-- namespace fail closed，因此它们对任何 tenant 都不可见（宁可少列，绝不错列）。
DROP PROCEDURE IF EXISTS xflow_add_execution_namespace_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_execution_namespace_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'namespace'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN namespace VARCHAR(64) NOT NULL DEFAULT ''
                COMMENT '服务端签发的隔离域；空串表示本列新增前写入的未归属行，对任何 namespace 查询均不可见（fail-closed）'
                AFTER execution_id;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_execution_namespace_column();
DROP PROCEDURE IF EXISTS xflow_add_execution_namespace_column;


-- 列举索引 (namespace, created_at)。列举按 namespace 等值过滤、created_at 倒序
-- 取页，索引把过滤与排序都收进一次范围扫描；id 只是同一毫秒内的稳定 tiebreak，
-- 不需要进索引（InnoDB 二级索引项尾部已经隐含主键）。
DROP PROCEDURE IF EXISTS xflow_add_execution_namespace_index;
DELIMITER $$
CREATE PROCEDURE xflow_add_execution_namespace_index()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND INDEX_NAME = 'idx_namespace_created_at'
    ) THEN
        ALTER TABLE xflow_executions
            ADD INDEX idx_namespace_created_at (namespace, created_at);
    END IF;
END$$
DELIMITER ;
CALL xflow_add_execution_namespace_index();
DROP PROCEDURE IF EXISTS xflow_add_execution_namespace_index;

-- 执行记录的 workflow_id 列。与 namespace 同一条纯 ADD COLUMN：NOT NULL
-- DEFAULT '' 是常量缺省，不是数据转换，MySQL 8 对它可以走 INSTANT DDL，历史行
-- 不需要重写。不要在这一步给历史行"猜"一个 workflow —— 执行行里没有任何列能可
-- 靠地推导出它（workflow_name 只是展示字符串，不是身份），猜错会把一次执行塞进
-- 另一个工作流的运行记录。历史行保持 ''，即"未归属"；store.ListExecutions 的
-- workflow_id 过滤只做等值匹配，空串因此对任何工作流过滤都不可见（fail-closed）。
DROP PROCEDURE IF EXISTS xflow_add_execution_workflow_id_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_execution_workflow_id_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'workflow_id'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN workflow_id VARCHAR(64) NOT NULL DEFAULT ''
                COMMENT '执行所属工作流的服务端 id（提交时由 definition 写入）；空串表示本列新增前写入或提交未携带 definition 的未归属行，对任何 workflow_id 过滤均不可见（fail-closed）'
                AFTER namespace;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_execution_workflow_id_column();
DROP PROCEDURE IF EXISTS xflow_add_execution_workflow_id_column;


-- 列举索引 (namespace, workflow_id, created_at)。按工作流过滤的列举把 namespace
-- 与 workflow_id 两个等值条件、created_at 倒序取页都收进一次范围扫描；不带
-- workflow_id 的列举仍走 idx_namespace_created_at。id 只是同一毫秒内的稳定
-- tiebreak，不需要进索引（InnoDB 二级索引项尾部已经隐含主键）。
DROP PROCEDURE IF EXISTS xflow_add_execution_workflow_id_index;
DELIMITER $$
CREATE PROCEDURE xflow_add_execution_workflow_id_index()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND INDEX_NAME = 'idx_namespace_workflow_id_created_at'
    ) THEN
        ALTER TABLE xflow_executions
            ADD INDEX idx_namespace_workflow_id_created_at (namespace, workflow_id, created_at);
    END IF;
END$$
DELIMITER ;
CALL xflow_add_execution_workflow_id_index();
DROP PROCEDURE IF EXISTS xflow_add_execution_workflow_id_index;

-- 统计覆盖索引 (namespace, created_at, status, workflow_id)。/v1/executions/stats
-- 的两种查询都是「一个 namespace 的 created_at 区间，按 status 分组计数」：
-- namespace 等值与 created_at 范围用前两列做范围扫描，status 与 workflow_id 都在
-- 索引里，计数不需要回表。workflow_id 放最后一列只是为了让按工作流过滤的统计也
-- 能用上同一索引前缀，它不承担排序职责。已有的
-- idx_namespace_workflow_id_created_at 继续服务按工作流列举与 recent/分位数的
-- 采样查询；两个索引职责不同，不要合并。
DROP PROCEDURE IF EXISTS xflow_add_execution_stats_index;
DELIMITER $$
CREATE PROCEDURE xflow_add_execution_stats_index()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND INDEX_NAME = 'idx_namespace_created_status'
    ) THEN
        ALTER TABLE xflow_executions
            ADD INDEX idx_namespace_created_status (namespace, created_at, status, workflow_id);
    END IF;
END$$
DELIMITER ;
CALL xflow_add_execution_stats_index();
DROP PROCEDURE IF EXISTS xflow_add_execution_stats_index;

-- 节点计时列 started_at / finished_at。与其余补列同一写法：CREATE TABLE IF NOT
-- EXISTS 对已存在的表是 no-op，故用 INFORMATION_SCHEMA 守卫逐列补。两列都 NULL
-- 而非 DEFAULT：NULL 表达"这个事实没发生过"（尚未开始 / 尚未结束 / 本列新增前的
-- 历史行），与 epoch 或 0 区分开。写侧一次写入后不再覆盖（ON CONFLICT 用
-- COALESCE(existing, new)），所以重试不会改写首次 started，重复提交不会改写首次
-- finished。
DROP PROCEDURE IF EXISTS xflow_add_node_timing_columns;
DELIMITER $$
CREATE PROCEDURE xflow_add_node_timing_columns()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_nodes'
          AND COLUMN_NAME = 'started_at'
    ) THEN
        ALTER TABLE xflow_nodes
            ADD COLUMN started_at DATETIME(3) NULL
                COMMENT '首次发放租约的时间；NULL = 从未开始（跳过/种子节点或本列新增前的历史行）'
                AFTER timeout_at;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_nodes'
          AND COLUMN_NAME = 'finished_at'
    ) THEN
        ALTER TABLE xflow_nodes
            ADD COLUMN finished_at DATETIME(3) NULL
                COMMENT '首次进入终态的时间；NULL = 尚未结束（或本列新增前的历史行）'
                AFTER started_at;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_node_timing_columns();
DROP PROCEDURE IF EXISTS xflow_add_node_timing_columns;

-- 执行行统计列 trigger_kind / node_total / finished_at。与节点计时列同一写法：
-- 三列各自用 INFORMATION_SCHEMA 守卫补齐，任意中间态可幂等收敛。finished_at 是
-- write-once：UpdateExecutionStatus 只在进入终态时用 COALESCE(finished_at, ?)
-- 写入，重复的终态写不会改写首次完成时间，非终态迁移则完全不碰它。trigger_kind
-- 与 node_total 用 DEFAULT（'' / 0）而非 NULL：两者都有明确的"未知"表达，且
-- 老表补列只能是带缺省值的形式。
DROP PROCEDURE IF EXISTS xflow_add_execution_stats_columns;
DELIMITER $$
CREATE PROCEDURE xflow_add_execution_stats_columns()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'trigger_kind'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN trigger_kind VARCHAR(32) NOT NULL DEFAULT ''
                COMMENT '服务端推导的触发来源；空串 = 未知（本列新增前的历史行）'
                AFTER error_msg;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'node_total'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN node_total INT NOT NULL DEFAULT 0
                COMMENT '创建时图包含的节点数；0 = 未知（历史行或无图的种子）'
                AFTER trigger_kind;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'finished_at'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN finished_at DATETIME(3) NULL
                COMMENT '首次进入终态的时间，write-once；NULL = 尚未结束或本列新增前的历史行'
                AFTER node_total;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_execution_stats_columns();
DROP PROCEDURE IF EXISTS xflow_add_execution_stats_columns;

-- 受控 Patch-and-Resume 的不可篡改审计列。NULL 而非 DEFAULT：NULL 表达"本次执行
-- 不是补丁 rerun"（包括本列新增前的全部历史行），与空数组区分开。写入侧只在
-- len(PatchedNodes)>0 时写一次，之后不再覆盖；读取侧把 NULL 读回为空列表。
DROP PROCEDURE IF EXISTS xflow_add_execution_patched_nodes_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_execution_patched_nodes_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'patched_nodes'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN patched_nodes JSON NULL
                COMMENT '受控 Patch-and-Resume 提供的祖先节点名 JSON 数组；NULL = 非补丁 rerun（或本列新增前的历史行）'
                AFTER params;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_execution_patched_nodes_column();
DROP PROCEDURE IF EXISTS xflow_add_execution_patched_nodes_column;

-- Runner pool 绑定与 credential rotation 列。CREATE TABLE IF NOT EXISTS 对老表是
-- no-op，故每列和索引独立用 INFORMATION_SCHEMA 守卫，任意中间态都能幂等收敛。
DROP PROCEDURE IF EXISTS xflow_add_registration_code_pool_column;
DELIMITER $$
CREATE PROCEDURE xflow_add_registration_code_pool_column()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_registration_codes'
          AND COLUMN_NAME = 'pool_id'
    ) THEN
        ALTER TABLE xflow_registration_codes
            ADD COLUMN pool_id VARCHAR(64) NOT NULL DEFAULT ''
                COMMENT '绑定的 runner pool；空串表示 legacy pool-less code' AFTER use_count;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_registration_codes'
          AND INDEX_NAME = 'idx_registration_code_pool'
    ) THEN
        ALTER TABLE xflow_registration_codes
            ADD INDEX idx_registration_code_pool (pool_id);
    END IF;
END$$
DELIMITER ;
CALL xflow_add_registration_code_pool_column();
DROP PROCEDURE IF EXISTS xflow_add_registration_code_pool_column;

DROP PROCEDURE IF EXISTS xflow_add_issued_identity_rotation_columns;
DELIMITER $$
CREATE PROCEDURE xflow_add_issued_identity_rotation_columns()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND COLUMN_NAME = 'scope_name'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD COLUMN scope_name VARCHAR(255) NULL
                COMMENT 'RunnerPolicy.Name；历史 NULL 行读取时从 runner_id 派生' AFTER id_prefix;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND COLUMN_NAME = 'pool_id'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD COLUMN pool_id VARCHAR(64) NOT NULL DEFAULT ''
                COMMENT '所属 runner pool；空串表示 legacy identity' AFTER owner_namespace;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND COLUMN_NAME = 'credential_generation'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD COLUMN credential_generation BIGINT NOT NULL DEFAULT 0
                COMMENT 'token 代次；0 是历史行，读取时按 1' AFTER revoked_at;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND COLUMN_NAME = 'previous_token_hash'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD COLUMN previous_token_hash BINARY(32) NULL
                COMMENT '上一代 token 的 sha256；NULL 表示无上一代' AFTER credential_generation;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND COLUMN_NAME = 'previous_token_valid_until'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD COLUMN previous_token_valid_until DATETIME(3) NULL
                COMMENT '上一代 token 宽限截止时间；NULL 表示不接受' AFTER previous_token_hash;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_issued_identities'
          AND INDEX_NAME = 'idx_issued_identity_pool'
    ) THEN
        ALTER TABLE xflow_issued_identities
            ADD INDEX idx_issued_identity_pool (pool_id);
    END IF;
END$$
DELIMITER ;
CALL xflow_add_issued_identity_rotation_columns();
DROP PROCEDURE IF EXISTS xflow_add_issued_identity_rotation_columns;


-- Runner instance lifecycle columns. Existing rows were active before pruning
-- existed, so their state-change baseline is their creation time.
-- xflow_runner_pools.require_system_id is dropped: since stage 3.7 system_id is
-- mandatory on every enrollment, so the switch has no meaning left.
DROP PROCEDURE IF EXISTS xflow_migrate_runner_instance_lifecycle;
DELIMITER $$
CREATE PROCEDURE xflow_migrate_runner_instance_lifecycle()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_runner_instances'
          AND COLUMN_NAME = 'state_changed_at'
    ) THEN
        ALTER TABLE xflow_runner_instances
            ADD COLUMN state_changed_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                AFTER last_enrolled_at;
        UPDATE xflow_runner_instances SET state_changed_at = created_at;
    END IF;
    IF EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_runner_pools'
          AND COLUMN_NAME = 'require_system_id'
    ) THEN
        ALTER TABLE xflow_runner_pools DROP COLUMN require_system_id;
    END IF;
END$$
DELIMITER ;
CALL xflow_migrate_runner_instance_lifecycle();
DROP PROCEDURE IF EXISTS xflow_migrate_runner_instance_lifecycle;

-- 节点失败分类列 error_kind / error_code / retryable。与其余补列同一写法：
-- CREATE TABLE IF NOT EXISTS 对已存在的表是 no-op，故用 INFORMATION_SCHEMA 守卫
-- 逐列补。error_kind 与 error_code 用 NOT NULL DEFAULT ''，空串就是"未分类"；
-- retryable 必须 NULLable：NULL 表示"从未分类"，与显式 false（已分类且不可重试）
-- 是两个不同事实，用 DEFAULT 0 会把两者混为一谈。
DROP PROCEDURE IF EXISTS xflow_add_node_classification_columns;
DELIMITER $$
CREATE PROCEDURE xflow_add_node_classification_columns()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_nodes'
          AND COLUMN_NAME = 'error_kind'
    ) THEN
        ALTER TABLE xflow_nodes
            ADD COLUMN error_kind VARCHAR(32) NOT NULL DEFAULT ''
                COMMENT '失败分类（transient/permanent/business/error_port）；空串 = 未分类（或本列新增前的历史行）'
                AFTER finished_at;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_nodes'
          AND COLUMN_NAME = 'error_code'
    ) THEN
        ALTER TABLE xflow_nodes
            ADD COLUMN error_code VARCHAR(128) NOT NULL DEFAULT ''
                COMMENT '稳定机器可读错误码；空串 = 未分类'
                AFTER error_kind;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_nodes'
          AND COLUMN_NAME = 'retryable'
    ) THEN
        ALTER TABLE xflow_nodes
            ADD COLUMN retryable TINYINT(1) NULL
                COMMENT '是否可重试：1/0 为已分类结论；NULL = 未分类（与显式不可重试区分）'
                AFTER error_code;
    END IF;
END$$
DELIMITER ;
CALL xflow_add_node_classification_columns();
DROP PROCEDURE IF EXISTS xflow_add_node_classification_columns;

-- 父子执行索引列 parent_execution_id / parent_node / rerun_from 与
-- idx_namespace_parent_created。CREATE TABLE IF NOT EXISTS 对已存在的表是 no-op，
-- 因此用 INFORMATION_SCHEMA 守卫逐列/逐索引幂等补齐。三列均 NOT NULL DEFAULT ''，
-- 空串就是"根执行" / "非子工作流" / "非 rerun"，与历史行一致。
DROP PROCEDURE IF EXISTS xflow_add_execution_parent_columns;
DELIMITER $$
CREATE PROCEDURE xflow_add_execution_parent_columns()
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'parent_execution_id'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN parent_execution_id VARCHAR(64) NOT NULL DEFAULT ''
                COMMENT '父执行 ID（rerun 来源或 subworkflow 父执行）；空串 = 根执行'
                AFTER workflow_name;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'parent_node'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN parent_node VARCHAR(255) NOT NULL DEFAULT ''
                COMMENT 'subworkflow 子执行对应的父执行节点名；空串 = 非子工作流'
                AFTER parent_execution_id;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND COLUMN_NAME = 'rerun_from'
    ) THEN
        ALTER TABLE xflow_executions
            ADD COLUMN rerun_from VARCHAR(255) NOT NULL DEFAULT ''
                COMMENT 'rerun 起始节点名；空串 = 非 rerun'
                AFTER parent_node;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = 'xflow_executions'
          AND INDEX_NAME = 'idx_namespace_parent_created'
    ) THEN
        ALTER TABLE xflow_executions
            ADD INDEX idx_namespace_parent_created (namespace, parent_execution_id, created_at);
    END IF;
END$$
DELIMITER ;
CALL xflow_add_execution_parent_columns();
DROP PROCEDURE IF EXISTS xflow_add_execution_parent_columns;
