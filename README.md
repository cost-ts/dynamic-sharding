# Dynamic Sharding

面向 Spring Boot 3 + MyBatis / MyBatis-Plus 的**单库容量感知动态水平分表与自动扩容组件**（支持 **达梦 8 / MySQL 8**，原生支持 **单列与多列联合分表键**、**零重启热扩容**、**ShardingSphere 无缝共存**、**单机/Redis 分布式锁** 与 **FFD 历史数据平滑迁移**）。

## 模块结构

| 模块 | 职责 |
|---|---|
| `dynamic-sharding-core` | 核心路由引擎、单列/多列联合 `ShardKey` 编解码、`TransmittableThreadLocal` 路由上下文、O(n) 词法 SQL 改写器、MyBatis 拦截器、FFD 迁移/对账/补偿、数据库方言与分布式锁 SPI |
| `dynamic-sharding-dialect-dm8` | 达梦 8 方言：`SP_TABLEDEF` 模板表 DDL 自动克隆、`TABLE_USED_SPACE * PAGE()` 空间水位、`ALL_TABLES/ALL_INDEXES` 校验、`ROWNUM` 分批清理 |
| `dynamic-sharding-dialect-mysql` | MySQL 8 方言：`CREATE TABLE ... LIKE` 模板表克隆、`information_schema.TABLES` 空间水位、`LIMIT` 分批清理 |
| `dynamic-sharding-spring-boot-starter` | Spring Boot 3 自动装配、`@ShardRoute` SpEL 注解与 AOP、ShardingSphere 5.x 零代码桥接、Redis 分布式锁适配器、可选内置运维 REST 接口 |

## 快速接入

### 1. 引入依赖

```xml
<dependency>
    <groupId>com.dynamic.sharding</groupId>
    <artifactId>dynamic-sharding-spring-boot-starter</artifactId>
    <version>1.0.0-SNAPSHOT</version>
</dependency>
```

### 2. 初始化元表

执行 `sql/dm8_init_meta_tables.sql`（达梦 8）或 `sql/mysql8_init_meta_tables.sql`（MySQL 8），或开发测试环境开启 `dynamic-sharding.auto-init-meta-tables: true`。

### 3. 配置 `application.yml`

```yaml
dynamic-sharding:
  enabled: true
  dialect: auto              # auto / dm8 / mysql
  lock-mode: local           # local（单实例） / redis（多实例集群）
  fail-on-missing-context: true
  admin-api-enabled: true
  tables:
    # 单列分表键示例
    CASE_SCENE_REPO_INFO:
      sharding-column: CASE_ID
      row-threshold: 600000
      byte-threshold: 1073741824
      master-table: CASE_BASIC_INFO
      indexes:
        - name-suffix: UK_BIZ
          unique: true
          columns: [CASE_ID, SCENE_REPO_ID, SCENE_ID, DEVICE_ID, DATA_TIME]

    # 多列联合分表键示例（3 字段联合）
    ORDER_DETAIL:
      sharding-columns: [AREA_ID, BIZ_YEAR, CASE_ID]
      row-threshold: 500000
      byte-threshold: 1073741824
      indexes:
        - name-suffix: IDX_COMP_KEY
          columns: [AREA_ID, BIZ_YEAR, CASE_ID]
```

### 4. 三种接入方式（按改造成本从低到高）

- **老查询零改动（默认开启 `auto-route-from-sql-params: true`）**：带分表键等值条件的单对象 `SELECT / UPDATE / DELETE` 自动从 SQL 绑定参数提取单/多列分表键并路由；
- **声明式注解 `@ShardRoute`**（单对象入口 1 行注解）：
  ```java
  @ShardRoute(table = "ORDER_DETAIL", keys = {"#areaId", "#bizYear", "#caseId"}, mode = ShardRouteMode.ENSURE_ACTIVE, estimatedRows = "#items.size()")
  public void saveOrder(String areaId, int bizYear, String caseId, List<OrderItem> items) {
      orderDetailMapper.batchInsert(items);
  }
  ```
- **通用反射执行器 `ShardDaoTemplate`**（自动反射 DAO 泛型 DO 表名与分表键 `MethodHandle`，覆盖批写、`updateBatchById`、跨表 `IN` 聚合与安全删除）：
  ```java
  shardDaoTemplate.saveBatch(orderDetailMapper, items, (dao, batch) -> dao.batchInsert(batch));
  shardDaoTemplate.updateBatchById(orderDetailMapper, items, (dao, batch) -> dao.updateBatchById(batch));
  ```

## 构建、打包与私服发布

> 环境要求：**JDK 17**、**Maven 3.8.6+**。根 `pom.xml` 已内置 `maven-source-plugin`，打包会自动附带 `-sources.jar`。

### 1. 本地编译、测试并安装到本地仓库

```bash
cd dynamic-sharding

# 全量测试、打包并安装全部 5 个模块（含 -sources.jar）到本地仓库
mvn clean install

# 本地缓存齐全时可离线构建
mvn clean install -o
```

安装完成后，本机其他项目即可直接引入 `com.dynamic.sharding:dynamic-sharding-spring-boot-starter:1.0.0-SNAPSHOT` 联调。

### 2. 发布到公司 Maven 私服（Nexus）

1. 取消根 `pom.xml` 底部 `<distributionManagement>` 注释，填入公司 Nexus 的 Releases / Snapshots 地址；
2. 确认本机 Maven `settings.xml` 的 `<servers>` 中已配置对应 `<id>`（`nexus-releases` / `nexus-snapshots`）的发布账号密码；
3. 如需发正式版（非 SNAPSHOT），先批量改版本号：
   ```bash
   mvn versions:set -DnewVersion=1.0.0 -DgenerateBackupPoms=false
   ```
4. 执行测试并推送私服：
   ```bash
   mvn clean deploy
   ```
5. 发版后确认 Nexus 中 5 个模块（`dynamic-sharding`、`core`、`dialect-dm8`、`dialect-mysql`、`spring-boot-starter`）的 `.jar`、`-sources.jar` 与 `.pom` 均上传成功。
