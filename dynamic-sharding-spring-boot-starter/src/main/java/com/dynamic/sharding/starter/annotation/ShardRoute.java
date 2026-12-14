package com.dynamic.sharding.starter.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 声明式动态分表路由注解（支持单列与多列联合分表键 SpEL 表达式）。
 *
 * <p>单键示例：</p>
 * <pre>{@code
 * @ShardRoute(table = "CASE_SCENE_REPO_INFO", keys = "#caseId")
 * public List<CaseSceneDO> queryByCase(String caseId) { ... }
 * }</pre>
 *
 * <p>三字段联合分表键示例：</p>
 * <pre>{@code
 * @ShardRoute(table = "ORDER_DETAIL", keys = {"#tenantId", "#bizYear", "#orderId"}, mode = ShardRouteMode.ENSURE_ACTIVE)
 * public void saveOrder(String tenantId, int bizYear, String orderId, List<OrderItem> items) { ... }
 * }</pre>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface ShardRoute {

    /** 逻辑表名（需在 {@code dynamic-sharding.tables} 中声明） */
    String table();

    /** 一个或多个 SpEL 表达式，顺序必须与配置中的 {@code sharding-columns} 一致 */
    String[] keys();

    /** 路由模式，默认 {@link ShardRouteMode#READ_ONLY} */
    ShardRouteMode mode() default ShardRouteMode.READ_ONLY;

    /** 可选预估写入行数 SpEL 表达式（仅 {@code ENSURE_ACTIVE} 模式生效，例如 {@code "#items.size()"}） */
    String estimatedRows() default "";
}
