package com.dynamic.sharding.core.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * 通用分表键值（支持单列键与多列联合键）。
 *
 * <p>编码规则（保证无歧义且支持前缀反查）：</p>
 * <ul>
 *     <li>单列键（1 个值）：原样输出（若不含分隔符与转义符），与既有单键路由表 100% 兼容；</li>
 *     <li>多列联合键（N 个值）：按声明顺序逐段转义（{@code %} -> {@code %25}，{@code |} -> {@code %7C}）
 *     并以 {@code |} 拼接，例如 {@code [YN, 2027, CASE01]} -> {@code YN|2027|CASE01}；</li>
 *     <li>前缀编码：给定前 M 列（M &lt; N）生成 {@code v1|v2|}，可在 {@code SHARD_OBJECT_ROUTE} 中通过
 *     {@code OBJECT_ID LIKE 'v1|v2|%'} 精确缩小命中的物理分表范围。</li>
 * </ul>
 */
public final class ShardKey {

    public static final char SEPARATOR = '|';

    private final List<String> values;
    private final String encoded;

    private ShardKey(List<String> values) {
        if (values == null || values.isEmpty()) {
            throw new IllegalArgumentException("分表键值不能为空");
        }
        List<String> normalized = new ArrayList<>(values.size());
        for (int i = 0; i < values.size(); i++) {
            String raw = values.get(i);
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("分表键第 " + (i + 1) + " 个字段值为空");
            }
            normalized.add(raw.trim());
        }
        this.values = Collections.unmodifiableList(normalized);
        this.encoded = encodeValues(this.values);
    }

    public static ShardKey of(Object... keyValues) {
        if (keyValues == null || keyValues.length == 0) {
            throw new IllegalArgumentException("分表键值不能为空");
        }
        List<String> list = new ArrayList<>(keyValues.length);
        for (Object val : keyValues) {
            if (val == null) {
                throw new IllegalArgumentException("分表键字段值不能为 null");
            }
            list.add(String.valueOf(val));
        }
        return new ShardKey(list);
    }

    public static ShardKey ofList(List<?> keyValues) {
        if (keyValues == null || keyValues.isEmpty()) {
            throw new IllegalArgumentException("分表键值列表不能为空");
        }
        List<String> list = new ArrayList<>(keyValues.size());
        for (Object val : keyValues) {
            if (val == null) {
                throw new IllegalArgumentException("分表键字段值不能为 null");
            }
            list.add(String.valueOf(val));
        }
        return new ShardKey(list);
    }

    /**
     * 将已编码的 {@code OBJECT_ID} 字符串按期望维度还原为 {@link ShardKey}。
     */
    public static ShardKey decode(String encoded, int expectedColumns) {
        if (encoded == null || encoded.isBlank()) {
            throw new IllegalArgumentException("编码后的分表键不能为空");
        }
        if (expectedColumns <= 1) {
            return new ShardKey(List.of(encoded));
        }
        List<String> parts = new ArrayList<>(expectedColumns);
        int start = 0;
        for (int i = 0; i < encoded.length(); i++) {
            if (encoded.charAt(i) == SEPARATOR) {
                parts.add(unescapeSegment(encoded.substring(start, i)));
                start = i + 1;
            }
        }
        parts.add(unescapeSegment(encoded.substring(start)));
        if (parts.size() != expectedColumns) {
            throw new IllegalArgumentException("复合分表键维度不匹配: expected=" + expectedColumns + ", actual=" + parts.size() + ", raw=" + encoded);
        }
        return new ShardKey(parts);
    }

    /**
     * 生成前缀匹配的编码串（供多列分表键只提供前 M 列时缩小物理表范围）。
     */
    public static String encodePrefix(List<?> prefixValues) {
        if (prefixValues == null || prefixValues.isEmpty()) {
            throw new IllegalArgumentException("前缀分表键值不能为空");
        }
        StringBuilder sb = new StringBuilder();
        for (Object val : prefixValues) {
            if (val == null || String.valueOf(val).isBlank()) {
                throw new IllegalArgumentException("前缀分表键值不能包含空值");
            }
            sb.append(escapeSegment(String.valueOf(val).trim())).append(SEPARATOR);
        }
        return sb.toString();
    }

    public List<String> getValues() {
        return values;
    }

    public int size() {
        return values.size();
    }

    public String getEncoded() {
        return encoded;
    }

    private static String encodeValues(List<String> values) {
        if (values.size() == 1) {
            return values.get(0);
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) {
                sb.append(SEPARATOR);
            }
            sb.append(escapeSegment(values.get(i)));
        }
        return sb.toString();
    }

    private static String escapeSegment(String segment) {
        if (segment.indexOf('%') < 0 && segment.indexOf(SEPARATOR) < 0) {
            return segment;
        }
        StringBuilder sb = new StringBuilder(segment.length() + 8);
        for (int i = 0; i < segment.length(); i++) {
            char c = segment.charAt(i);
            if (c == '%') {
                sb.append("%25");
            } else if (c == SEPARATOR) {
                sb.append("%7C");
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private static String unescapeSegment(String segment) {
        if (segment.indexOf('%') < 0) {
            return segment;
        }
        return segment.replace("%7C", "|").replace("%25", "%");
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ShardKey that)) {
            return false;
        }
        return Objects.equals(encoded, that.encoded) && Objects.equals(values, that.values);
    }

    @Override
    public int hashCode() {
        return Objects.hash(encoded, values);
    }

    @Override
    public String toString() {
        return encoded;
    }
}
