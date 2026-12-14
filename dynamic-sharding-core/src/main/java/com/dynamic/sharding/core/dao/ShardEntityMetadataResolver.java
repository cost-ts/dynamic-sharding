package com.dynamic.sharding.core.dao;

import com.dynamic.sharding.core.model.ShardTableRule;
import com.dynamic.sharding.core.registry.ShardRuleRegistry;
import org.springframework.core.ResolvableType;

import java.lang.annotation.Annotation;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * DAO / DO 反射元信息解析与缓存器。
 *
 * <p>零第三方注解编译依赖，自动兼容：</p>
 * <ul>
 *     <li>通过 DAO 接口（包括 MyBatis JDK Proxy、MyBatis-Plus {@code BaseMapper<T>}、自定义泛型 DAO）反射提取泛型实体 DO；</li>
 *     <li>从 DO 上按优先级识别表名：MyBatis-Plus {@code @TableName} -> JPA {@code @Table} -> 类名驼峰转大写下划线（自动剥离 DO/PO/Entity 后缀）；</li>
 *     <li>将 {@code shardingColumns}（支持 1～N 列）映射至 DO 字段/Getter 并编译为 {@link MethodHandle} 缓存。</li>
 * </ul>
 */
public class ShardEntityMetadataResolver {

    private final ShardRuleRegistry ruleRegistry;
    private final ConcurrentHashMap<Class<?>, ShardEntityMetadata> entityCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Class<?>, ShardEntityMetadata> daoCache = new ConcurrentHashMap<>();

    public ShardEntityMetadataResolver(ShardRuleRegistry ruleRegistry) {
        this.ruleRegistry = ruleRegistry;
    }

    /**
     * 通过 DAO 实例（或 MyBatis Mapper 代理）反射解析其对应的 DO 及分表元信息。
     */
    public ShardEntityMetadata resolveByDao(Object dao) {
        if (dao == null) {
            throw new IllegalArgumentException("DAO 实例不能为空");
        }
        Class<?> daoType = resolveDaoType(dao);
        return daoCache.computeIfAbsent(daoType, type -> {
            Class<?> entityClass = extractEntityClassFromDao(type)
                    .orElseThrow(() -> new IllegalArgumentException(
                            "无法从 DAO [" + type.getName() + "] 反射提取已注册分表的实体 DO 泛型；请确认 DAO 继承了泛型基类或改用 resolveByEntityClass"));
            return resolveByEntityClass(entityClass);
        });
    }

    /**
     * 通过实体 DO 类解析并缓存其表名与全部单列/多列分表键 {@link MethodHandle}。
     */
    public ShardEntityMetadata resolveByEntityClass(Class<?> entityClass) {
        if (entityClass == null) {
            throw new IllegalArgumentException("实体类不能为空");
        }
        return entityCache.computeIfAbsent(entityClass, this::buildEntityMetadata);
    }

    private ShardEntityMetadata buildEntityMetadata(Class<?> entityClass) {
        String tableName = resolveTableNameFromEntity(entityClass);
        ShardTableRule rule = ruleRegistry.getRequiredRule(tableName);

        MethodHandles.Lookup lookup = MethodHandles.lookup();
        List<MethodHandle> getters = new ArrayList<>(rule.getShardingColumns().size());
        for (String col : rule.getShardingColumns()) {
            MethodHandle getter = findColumnGetterHandle(lookup, entityClass, col)
                    .orElseThrow(() -> new IllegalStateException("实体类 " + entityClass.getName()
                            + " 中未找到与分表键列 [" + col + "] 对应的字段或 Getter"));
            getters.add(getter);
        }
        return new ShardEntityMetadata(entityClass, rule, getters);
    }

    private Class<?> resolveDaoType(Object dao) {
        Class<?> clazz = dao.getClass();
        if (Proxy.isProxyClass(clazz)) {
            for (Class<?> iface : clazz.getInterfaces()) {
                if (!iface.getName().startsWith("org.springframework.") && !iface.getName().startsWith("java.")) {
                    return iface;
                }
            }
        }
        if (clazz.getName().contains("$$") && clazz.getSuperclass() != null && clazz.getSuperclass() != Object.class) {
            return clazz.getSuperclass();
        }
        return clazz;
    }

    private Optional<Class<?>> extractEntityClassFromDao(Class<?> daoType) {
        // 扫描 DAO 自身及所有父接口/父类的泛型参数，找到对应已注册分表逻辑表的 DO 类型
        ResolvableType root = ResolvableType.forClass(daoType);
        Optional<Class<?>> direct = scanGenerics(root);
        if (direct.isPresent()) {
            return direct;
        }
        for (ResolvableType iface : root.getInterfaces()) {
            Optional<Class<?>> found = scanGenericsRecursive(iface, 0);
            if (found.isPresent()) {
                return found;
            }
        }
        ResolvableType superType = root.getSuperType();
        if (superType != ResolvableType.NONE) {
            return scanGenericsRecursive(superType, 0);
        }
        return Optional.empty();
    }

    private Optional<Class<?>> scanGenericsRecursive(ResolvableType type, int depth) {
        if (type == ResolvableType.NONE || depth > 8) {
            return Optional.empty();
        }
        Optional<Class<?>> hit = scanGenerics(type);
        if (hit.isPresent()) {
            return hit;
        }
        for (ResolvableType iface : type.getInterfaces()) {
            Optional<Class<?>> sub = scanGenericsRecursive(iface, depth + 1);
            if (sub.isPresent()) {
                return sub;
            }
        }
        return scanGenericsRecursive(type.getSuperType(), depth + 1);
    }

    private Optional<Class<?>> scanGenerics(ResolvableType type) {
        for (ResolvableType generic : type.getGenerics()) {
            Class<?> candidate = generic.resolve();
            if (candidate == null || candidate == Object.class || candidate.isPrimitive()
                    || candidate.getName().startsWith("java.")) {
                continue;
            }
            String tableName = resolveTableNameFromEntity(candidate);
            if (ruleRegistry.isShardedTable(tableName)) {
                return Optional.of(candidate);
            }
        }
        return Optional.empty();
    }

    /**
     * 从实体类提取逻辑表名（兼容 MyBatis-Plus {@code @TableName}、JPA {@code @Table} 及驼峰命名约定）。
     */
    public String resolveTableNameFromEntity(Class<?> entityClass) {
        for (Annotation ann : entityClass.getAnnotations()) {
            String annName = ann.annotationType().getName();
            if ("com.baomidou.mybatisplus.annotation.TableName".equals(annName)) {
                String val = invokeStringAnnotationAttr(ann, "value");
                if (val != null && !val.isBlank()) {
                    return stripQuotes(val).toUpperCase(Locale.ROOT);
                }
            }
            if ("jakarta.persistence.Table".equals(annName) || "javax.persistence.Table".equals(annName)) {
                String val = invokeStringAnnotationAttr(ann, "name");
                if (val != null && !val.isBlank()) {
                    return stripQuotes(val).toUpperCase(Locale.ROOT);
                }
            }
        }
        String simple = entityClass.getSimpleName();
        if (simple.endsWith("DO") && simple.length() > 2) {
            simple = simple.substring(0, simple.length() - 2);
        } else if (simple.endsWith("PO") && simple.length() > 2) {
            simple = simple.substring(0, simple.length() - 2);
        } else if (simple.endsWith("Entity") && simple.length() > 6) {
            simple = simple.substring(0, simple.length() - 6);
        }
        return camelToUpperSnake(simple);
    }

    private Optional<MethodHandle> findColumnGetterHandle(MethodHandles.Lookup lookup,
                                                          Class<?> entityClass,
                                                          String columnName) {
        String expectedCamel = snakeToCamel(columnName);
        String expectedGetter = "get" + Character.toUpperCase(expectedCamel.charAt(0)) + expectedCamel.substring(1);

        // 1. 先按字段扫描（支持 @TableField / @Column 映射及驼峰名匹配）
        Class<?> curr = entityClass;
        while (curr != null && curr != Object.class) {
            for (Field field : curr.getDeclaredFields()) {
                if (Modifier.isStatic(field.getModifiers())) {
                    continue;
                }
                if (matchesColumn(field, columnName, expectedCamel)) {
                    Optional<MethodHandle> mh = toGetterHandle(lookup, entityClass, field);
                    if (mh.isPresent()) {
                        return mh;
                    }
                }
            }
            curr = curr.getSuperclass();
        }

        // 2. 兜底按标准 Getter 方法名查找（兼容 Java record 或纯接口属性）
        for (String methodName : List.of(expectedGetter, expectedCamel)) {
            try {
                Method m = entityClass.getMethod(methodName);
                if (m.getParameterCount() == 0 && m.getReturnType() != void.class) {
                    return Optional.of(lookup.unreflect(m));
                }
            } catch (NoSuchMethodException | IllegalAccessException ignored) {
                // ignore
            }
        }
        return Optional.empty();
    }

    private Optional<MethodHandle> toGetterHandle(MethodHandles.Lookup lookup, Class<?> entityClass, Field field) {
        String fname = field.getName();
        String getterName = "get" + Character.toUpperCase(fname.charAt(0)) + fname.substring(1);
        try {
            Method m = entityClass.getMethod(getterName);
            if (m.getParameterCount() == 0) {
                return Optional.of(lookup.unreflect(m));
            }
        } catch (NoSuchMethodException | IllegalAccessException ignored) {
            // fallback to direct field handle
        }
        try {
            field.setAccessible(true);
            return Optional.of(lookup.unreflectGetter(field));
        } catch (IllegalAccessException ex) {
            return Optional.empty();
        }
    }

    private boolean matchesColumn(Field field, String columnName, String expectedCamel) {
        for (Annotation ann : field.getAnnotations()) {
            String annName = ann.annotationType().getName();
            if ("com.baomidou.mybatisplus.annotation.TableField".equals(annName)) {
                String val = invokeStringAnnotationAttr(ann, "value");
                if (val != null && stripQuotes(val).equalsIgnoreCase(columnName)) {
                    return true;
                }
            }
            if ("jakarta.persistence.Column".equals(annName) || "javax.persistence.Column".equals(annName)) {
                String val = invokeStringAnnotationAttr(ann, "name");
                if (val != null && stripQuotes(val).equalsIgnoreCase(columnName)) {
                    return true;
                }
            }
        }
        String fname = field.getName();
        return fname.equalsIgnoreCase(expectedCamel)
                || fname.equalsIgnoreCase(columnName)
                || camelToUpperSnake(fname).equalsIgnoreCase(columnName);
    }

    private static String invokeStringAnnotationAttr(Annotation ann, String attrName) {
        try {
            Method m = ann.annotationType().getMethod(attrName);
            Object val = m.invoke(ann);
            return val == null ? null : String.valueOf(val);
        } catch (ReflectiveOperationException ex) {
            return null;
        }
    }

    private static String stripQuotes(String raw) {
        String s = raw.trim();
        if (s.length() >= 2 && ((s.startsWith("`") && s.endsWith("`")) || (s.startsWith("\"") && s.endsWith("\"")))) {
            return s.substring(1, s.length() - 1).trim();
        }
        return s;
    }

    private static String camelToUpperSnake(String camel) {
        StringBuilder sb = new StringBuilder(camel.length() + 8);
        for (int i = 0; i < camel.length(); i++) {
            char c = camel.charAt(i);
            if (Character.isUpperCase(c) && i > 0) {
                char prev = camel.charAt(i - 1);
                if (Character.isLowerCase(prev) || Character.isDigit(prev)) {
                    sb.append('_');
                }
            }
            sb.append(Character.toUpperCase(c));
        }
        return sb.toString();
    }

    private static String snakeToCamel(String snake) {
        String lower = snake.toLowerCase(Locale.ROOT);
        StringBuilder sb = new StringBuilder(lower.length());
        boolean upperNext = false;
        for (int i = 0; i < lower.length(); i++) {
            char c = lower.charAt(i);
            if (c == '_') {
                upperNext = true;
            } else if (upperNext) {
                sb.append(Character.toUpperCase(c));
                upperNext = false;
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }
}
