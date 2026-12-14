package com.dynamic.sharding.core.sql;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 词法级 SQL 逻辑表名改写器（O(n) 单次扫描，零外部 SQL 解析器依赖）。
 *
 * <p>安全保证：</p>
 * <ul>
 *     <li>自动跳过单引号字符串字面量、行注释 {@code --}、块注释 {@code /* ... * /}；</li>
 *     <li>仅改写表引用位置（{@code FROM / JOIN / INTO / UPDATE / TABLE / ,} 后紧跟的表标识符，
 *     支持 {@code schema.table}、双引号 {@code "table"}、反引号 {@code `table`}）；</li>
 *     <li>绝不误改字段名、别名或注释中的同名子串。</li>
 * </ul>
 */
public final class ShardSqlRewriter {

    private static final Set<String> TABLE_INTRO_KEYWORDS = Set.of(
            "FROM", "JOIN", "INTO", "UPDATE", "TABLE"
    );

    private ShardSqlRewriter() {
    }

    /**
     * 扫描 SQL 中所有在表引用位置出现的已注册逻辑表名（返回大写集合）。
     */
    public static Set<String> findReferencedTables(String sql, Set<String> registeredLogicTables) {
        if (sql == null || sql.isEmpty() || registeredLogicTables == null || registeredLogicTables.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> found = new LinkedHashSet<>();
        scan(sql, registeredLogicTables, Collections.emptyMap(), found, null);
        return found;
    }

    /**
     * 将 SQL 中命中的逻辑表名替换为对应的物理分表名。
     *
     * @param sql          原始 SQL
     * @param replacements 大写逻辑表名 -> 物理分表名
     */
    public static String rewrite(String sql, Map<String, String> replacements) {
        if (sql == null || sql.isEmpty() || replacements == null || replacements.isEmpty()) {
            return sql;
        }
        StringBuilder out = new StringBuilder(sql.length() + 32);
        boolean modified = scan(sql, replacements.keySet(), replacements, null, out);
        return modified ? out.toString() : sql;
    }

    private static boolean scan(String sql,
                                Set<String> targetTables,
                                Map<String, String> replacements,
                                Set<String> collector,
                                StringBuilder out) {
        int len = sql.length();
        int i = 0;
        boolean expectTable = false;
        boolean inFromClause = false;
        boolean modified = false;

        while (i < len) {
            char c = sql.charAt(i);

            // 1. 单引号字符串字面量
            if (c == '\'') {
                int start = i++;
                while (i < len) {
                    if (sql.charAt(i) == '\'') {
                        if (i + 1 < len && sql.charAt(i + 1) == '\'') {
                            i += 2;
                        } else {
                            i++;
                            break;
                        }
                    } else {
                        i++;
                    }
                }
                append(out, sql, start, i);
                continue;
            }

            // 2. 行注释 --
            if (c == '-' && i + 1 < len && sql.charAt(i + 1) == '-') {
                int start = i;
                i += 2;
                while (i < len && sql.charAt(i) != '\n') {
                    i++;
                }
                append(out, sql, start, i);
                continue;
            }

            // 3. 块注释 /* ... */
            if (c == '/' && i + 1 < len && sql.charAt(i + 1) == '*') {
                int start = i;
                i += 2;
                while (i + 1 < len && !(sql.charAt(i) == '*' && sql.charAt(i + 1) == '/')) {
                    i++;
                }
                i = Math.min(i + 2, len);
                append(out, sql, start, i);
                continue;
            }

            // 4. 空白字符
            if (Character.isWhitespace(c)) {
                appendChar(out, c);
                i++;
                continue;
            }

            // 5. 逗号在 FROM 子句中可能引入下一张表（FROM a, b）
            if (c == ',') {
                appendChar(out, c);
                if (inFromClause) {
                    expectTable = true;
                }
                i++;
                continue;
            }

            // 6. 括号重置表上下文
            if (c == '(' || c == ')' || c == ';') {
                appendChar(out, c);
                expectTable = false;
                if (c == ';') {
                    inFromClause = false;
                }
                i++;
                continue;
            }

            // 7. 标识符（裸标识符 / 双引号 / 反引号），支持 schema.table
            if (isIdentStart(c) || c == '"' || c == '`') {
                int tokenStart = i;
                IdentToken first = readIdentifier(sql, i);
                i = first.end;

                if (expectTable) {
                    // 检查是否为 schema.table 形式
                    int dotPos = skipSpaces(sql, i);
                    if (dotPos < len && sql.charAt(dotPos) == '.') {
                        int secondStart = skipSpaces(sql, dotPos + 1);
                        if (secondStart < len && (isIdentStart(sql.charAt(secondStart))
                                || sql.charAt(secondStart) == '"' || sql.charAt(secondStart) == '`')) {
                            IdentToken second = readIdentifier(sql, secondStart);
                            String upper = second.unquoted.toUpperCase(Locale.ROOT);
                            if (targetTables.contains(upper)) {
                                if (collector != null) {
                                    collector.add(upper);
                                }
                                String replacement = replacements.get(upper);
                                if (replacement != null && out != null) {
                                    out.append(sql, tokenStart, second.start);
                                    appendReplacement(out, second.quoteChar, replacement);
                                    modified = true;
                                } else {
                                    append(out, sql, tokenStart, second.end);
                                }
                            } else {
                                append(out, sql, tokenStart, second.end);
                            }
                            i = second.end;
                            expectTable = false;
                            continue;
                        }
                    }

                    String upper = first.unquoted.toUpperCase(Locale.ROOT);
                    // 遇到 LEFT/RIGHT/INNER/OUTER/CROSS/FULL 等 JOIN 修饰词时保持 expectTable
                    if (isJoinModifier(upper)) {
                        append(out, sql, tokenStart, first.end);
                        continue;
                    }
                    if (targetTables.contains(upper)) {
                        if (collector != null) {
                            collector.add(upper);
                        }
                        String replacement = replacements.get(upper);
                        if (replacement != null && out != null) {
                            appendReplacement(out, first.quoteChar, replacement);
                            modified = true;
                        } else {
                            append(out, sql, tokenStart, first.end);
                        }
                    } else {
                        append(out, sql, tokenStart, first.end);
                    }
                    expectTable = false;
                    continue;
                }

                // 非 expectTable 状态：识别关键字切换状态
                String upper = first.unquoted.toUpperCase(Locale.ROOT);
                append(out, sql, tokenStart, first.end);
                if (first.quoteChar == 0) {
                    if (TABLE_INTRO_KEYWORDS.contains(upper)) {
                        expectTable = true;
                        if ("FROM".equals(upper)) {
                            inFromClause = true;
                        }
                    } else if (endsFromClause(upper)) {
                        inFromClause = false;
                    }
                }
                continue;
            }

            appendChar(out, c);
            i++;
        }
        return modified;
    }

    private static IdentToken readIdentifier(String sql, int start) {
        int len = sql.length();
        char c = sql.charAt(start);
        if (c == '"' || c == '`') {
            int i = start + 1;
            while (i < len && sql.charAt(i) != c) {
                i++;
            }
            int end = Math.min(i + 1, len);
            String unquoted = sql.substring(start + 1, Math.min(i, len));
            return new IdentToken(start, end, unquoted, c);
        }
        int i = start + 1;
        while (i < len && isIdentPart(sql.charAt(i))) {
            i++;
        }
        return new IdentToken(start, i, sql.substring(start, i), (char) 0);
    }

    private static void appendReplacement(StringBuilder out, char quoteChar, String replacement) {
        if (quoteChar != 0) {
            out.append(quoteChar).append(replacement).append(quoteChar);
        } else {
            out.append(replacement);
        }
    }

    private static int skipSpaces(String sql, int idx) {
        int len = sql.length();
        while (idx < len && Character.isWhitespace(sql.charAt(idx))) {
            idx++;
        }
        return idx;
    }

    private static boolean isIdentStart(char c) {
        return Character.isLetter(c) || c == '_';
    }

    private static boolean isIdentPart(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    private static boolean isJoinModifier(String upper) {
        return "INNER".equals(upper) || "LEFT".equals(upper) || "RIGHT".equals(upper)
                || "FULL".equals(upper) || "OUTER".equals(upper) || "CROSS".equals(upper)
                || "STRAIGHT_JOIN".equals(upper);
    }

    private static boolean endsFromClause(String upper) {
        return "WHERE".equals(upper) || "GROUP".equals(upper) || "ORDER".equals(upper)
                || "HAVING".equals(upper) || "LIMIT".equals(upper) || "SET".equals(upper)
                || "UNION".equals(upper) || "VALUES".equals(upper);
    }

    private static void append(StringBuilder out, String sql, int start, int end) {
        if (out != null) {
            out.append(sql, start, end);
        }
    }

    private static void appendChar(StringBuilder out, char c) {
        if (out != null) {
            out.append(c);
        }
    }

    private record IdentToken(int start, int end, String unquoted, char quoteChar) {
    }
}
