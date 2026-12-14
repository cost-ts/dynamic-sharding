package com.dynamic.sharding.core.sql;

import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.model.ShardTableRule;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.mapping.ParameterMapping;
import org.apache.ibatis.mapping.ParameterMode;
import org.apache.ibatis.reflection.MetaObject;
import org.apache.ibatis.session.Configuration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * 轻量级 SQL 与 MyBatis 绑定参数分表键自动提取器（零外部 SQL 解析器依赖）。
 *
 * <p>支持两种自动提取模式：</p>
 * <ul>
 *     <li>{@code SELECT / UPDATE / DELETE}：扫描 {@code WHERE} 子句中的等值条件
 *     （{@code [alias.]COL = ?} 或字面量 {@code 'val' / 123}），在顶层不含歧义 {@code OR} 且单列仅绑定唯一值时，
 *     拼装完整单列或多列联合 {@link ShardKey}；</li>
 *     <li>{@code INSERT INTO table (col1, col2, ...) VALUES (?, ?, ...)}：按列位置从 {@code VALUES} 列表提取分表键值。</li>
 * </ul>
 */
public final class ShardSqlKeyExtractor {

    private ShardSqlKeyExtractor() {
    }

    public static Optional<ExtractedShardKey> extract(BoundSql boundSql,
                                                      Configuration configuration,
                                                      ShardTableRule rule) {
        String sql = boundSql.getSql();
        if (sql == null || sql.isBlank()) {
            return Optional.empty();
        }
        List<Token> tokens = tokenize(sql);
        if (tokens.isEmpty()) {
            return Optional.empty();
        }
        List<Object> paramValues = resolveBoundParameterValues(boundSql, configuration);

        String verb = tokens.get(0).upper();
        if ("INSERT".equals(verb)) {
            return extractFromInsert(tokens, paramValues, rule)
                    .map(key -> new ExtractedShardKey(SqlVerb.INSERT, key));
        }
        SqlVerb sqlVerb = switch (verb) {
            case "SELECT", "WITH" -> SqlVerb.SELECT;
            case "UPDATE" -> SqlVerb.UPDATE;
            case "DELETE" -> SqlVerb.DELETE;
            default -> SqlVerb.OTHER;
        };
        if (sqlVerb == SqlVerb.OTHER) {
            return Optional.empty();
        }
        return extractFromWhere(tokens, paramValues, rule)
                .map(key -> new ExtractedShardKey(sqlVerb, key));
    }

    private static Optional<ShardKey> extractFromWhere(List<Token> tokens,
                                                       List<Object> paramValues,
                                                       ShardTableRule rule) {
        int whereIdx = -1;
        int depth = 0;
        for (int i = 0; i < tokens.size(); i++) {
            Token t = tokens.get(i);
            if (t.type == TokenType.LPAREN) {
                depth++;
            } else if (t.type == TokenType.RPAREN) {
                depth = Math.max(0, depth - 1);
            } else if (depth == 0 && t.type == TokenType.WORD && "WHERE".equals(t.upper())) {
                whereIdx = i;
                break;
            }
        }
        if (whereIdx < 0) {
            return Optional.empty();
        }

        // 在顶层 WHERE（到 GROUP / ORDER / HAVING / LIMIT / UNION 之前）扫描等值条件
        Map<String, String> foundValues = new HashMap<>();
        depth = 0;
        for (int i = whereIdx + 1; i < tokens.size(); i++) {
            Token t = tokens.get(i);
            if (t.type == TokenType.LPAREN) {
                depth++;
                continue;
            }
            if (t.type == TokenType.RPAREN) {
                depth = Math.max(0, depth - 1);
                continue;
            }
            if (depth == 0 && t.type == TokenType.WORD) {
                String upper = t.upper();
                if (isPostWhereClause(upper)) {
                    break;
                }
                if ("OR".equals(upper)) {
                    // 顶层出现 OR 可能导致多路由歧义，保守放弃隐式路由
                    return Optional.empty();
                }
            }
            if (depth > 0) {
                continue;
            }
            if (t.type == TokenType.OP && "=".equals(t.text) && i > whereIdx + 1 && i + 1 < tokens.size()) {
                Token left = tokens.get(i - 1);
                Token right = tokens.get(i + 1);
                String colName = extractColumnName(left);
                if (colName != null && rule.getShardingColumns().contains(colName)) {
                    Optional<String> valOpt = extractScalarValue(right, paramValues);
                    if (valOpt.isEmpty()) {
                        return Optional.empty();
                    }
                    String prev = foundValues.putIfAbsent(colName, valOpt.get());
                    if (prev != null && !prev.equals(valOpt.get())) {
                        return Optional.empty();
                    }
                }
            }
        }

        return assembleShardKey(rule, foundValues);
    }

    private static Optional<ShardKey> extractFromInsert(List<Token> tokens,
                                                        List<Object> paramValues,
                                                        ShardTableRule rule) {
        // 寻找 INSERT INTO <table> (col1, col2, ...) VALUES (v1, v2, ...)
        int colOpen = -1;
        int colClose = -1;
        int valuesIdx = -1;
        for (int i = 0; i < tokens.size(); i++) {
            Token t = tokens.get(i);
            if (colOpen < 0 && t.type == TokenType.LPAREN) {
                colOpen = i;
            } else if (colOpen >= 0 && colClose < 0 && t.type == TokenType.RPAREN) {
                colClose = i;
            } else if (colClose > 0 && t.type == TokenType.WORD && "VALUES".equals(t.upper())) {
                valuesIdx = i;
                break;
            }
        }
        if (colOpen < 0 || colClose < 0 || valuesIdx < 0 || valuesIdx + 1 >= tokens.size()) {
            return Optional.empty();
        }

        List<String> insertCols = new ArrayList<>();
        for (int i = colOpen + 1; i < colClose; i++) {
            Token t = tokens.get(i);
            if (t.type == TokenType.WORD || t.type == TokenType.QUOTED_IDENT) {
                insertCols.add(t.upper());
            }
        }
        if (insertCols.isEmpty()) {
            return Optional.empty();
        }

        // 仅当单行 VALUES (...) 时安全提取（多行 VALUES (...), (...) 可能跨不同对象，交由 ShardDaoTemplate 处理）
        int valOpen = valuesIdx + 1;
        if (tokens.get(valOpen).type != TokenType.LPAREN) {
            return Optional.empty();
        }
        int valClose = -1;
        int depth = 0;
        for (int i = valOpen; i < tokens.size(); i++) {
            if (tokens.get(i).type == TokenType.LPAREN) {
                depth++;
            } else if (tokens.get(i).type == TokenType.RPAREN) {
                depth--;
                if (depth == 0) {
                    valClose = i;
                    break;
                }
            }
        }
        if (valClose < 0) {
            return Optional.empty();
        }
        // 若后面紧跟逗号 + 括号，说明是多行批量 INSERT，保守交由上层显式分组写
        if (valClose + 1 < tokens.size() && tokens.get(valClose + 1).type == TokenType.COMMA) {
            return Optional.empty();
        }

        // 拆分单行 VALUES 内每个顶层逗号分隔表达式
        List<List<Token>> valueExprs = new ArrayList<>();
        List<Token> current = new ArrayList<>();
        depth = 0;
        for (int i = valOpen + 1; i < valClose; i++) {
            Token t = tokens.get(i);
            if (t.type == TokenType.LPAREN) {
                depth++;
                current.add(t);
            } else if (t.type == TokenType.RPAREN) {
                depth--;
                current.add(t);
            } else if (depth == 0 && t.type == TokenType.COMMA) {
                valueExprs.add(current);
                current = new ArrayList<>();
            } else {
                current.add(t);
            }
        }
        if (!current.isEmpty()) {
            valueExprs.add(current);
        }
        if (valueExprs.size() != insertCols.size()) {
            return Optional.empty();
        }

        Map<String, String> foundValues = new HashMap<>();
        for (int i = 0; i < insertCols.size(); i++) {
            String col = insertCols.get(i);
            if (!rule.getShardingColumns().contains(col)) {
                continue;
            }
            List<Token> expr = valueExprs.get(i);
            if (expr.size() != 1) {
                return Optional.empty();
            }
            Optional<String> val = extractScalarValue(expr.get(0), paramValues);
            if (val.isEmpty()) {
                return Optional.empty();
            }
            foundValues.put(col, val.get());
        }
        return assembleShardKey(rule, foundValues);
    }

    private static Optional<ShardKey> assembleShardKey(ShardTableRule rule, Map<String, String> foundValues) {
        List<String> cols = rule.getShardingColumns();
        if (foundValues.size() < cols.size()) {
            return Optional.empty();
        }
        List<String> ordered = new ArrayList<>(cols.size());
        for (String col : cols) {
            String val = foundValues.get(col);
            if (val == null || val.isBlank()) {
                return Optional.empty();
            }
            ordered.add(val);
        }
        return Optional.of(ShardKey.ofList(ordered));
    }

    private static String extractColumnName(Token token) {
        if (token.type == TokenType.WORD || token.type == TokenType.QUOTED_IDENT) {
            String raw = token.text;
            int dot = raw.lastIndexOf('.');
            String col = dot >= 0 ? raw.substring(dot + 1) : raw;
            if ((col.startsWith("\"") && col.endsWith("\"")) || (col.startsWith("`") && col.endsWith("`"))) {
                col = col.substring(1, col.length() - 1);
            }
            return col.trim().toUpperCase(Locale.ROOT);
        }
        return null;
    }

    private static Optional<String> extractScalarValue(Token token, List<Object> paramValues) {
        if (token.type == TokenType.PARAM) {
            if (token.paramIndex < 0 || token.paramIndex >= paramValues.size()) {
                return Optional.empty();
            }
            Object val = paramValues.get(token.paramIndex);
            if (val == null) {
                return Optional.empty();
            }
            String s = String.valueOf(val).trim();
            return s.isEmpty() ? Optional.empty() : Optional.of(s);
        }
        if (token.type == TokenType.STRING_LITERAL || token.type == TokenType.NUMBER_LITERAL) {
            String s = token.text.trim();
            return s.isEmpty() ? Optional.empty() : Optional.of(s);
        }
        return Optional.empty();
    }

    private static List<Object> resolveBoundParameterValues(BoundSql boundSql, Configuration configuration) {
        List<ParameterMapping> mappings = boundSql.getParameterMappings();
        if (mappings == null || mappings.isEmpty()) {
            return List.of();
        }
        Object paramObj = boundSql.getParameterObject();
        MetaObject metaObject = (paramObj == null || configuration == null)
                ? null : configuration.newMetaObject(paramObj);

        List<Object> values = new ArrayList<>(mappings.size());
        for (ParameterMapping pm : mappings) {
            if (pm.getMode() == ParameterMode.OUT) {
                continue;
            }
            String prop = pm.getProperty();
            Object val;
            if (boundSql.hasAdditionalParameter(prop)) {
                val = boundSql.getAdditionalParameter(prop);
            } else if (paramObj == null) {
                val = null;
            } else if (configuration != null && configuration.getTypeHandlerRegistry().hasTypeHandler(paramObj.getClass())) {
                val = paramObj;
            } else if (metaObject != null) {
                val = metaObject.getValue(prop);
            } else {
                val = null;
            }
            values.add(val);
        }
        return values;
    }

    private static List<Token> tokenize(String sql) {
        List<Token> tokens = new ArrayList<>();
        int len = sql.length();
        int i = 0;
        int paramCounter = 0;

        while (i < len) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            // 行注释
            if (c == '-' && i + 1 < len && sql.charAt(i + 1) == '-') {
                i += 2;
                while (i < len && sql.charAt(i) != '\n') {
                    i++;
                }
                continue;
            }
            // 块注释
            if (c == '/' && i + 1 < len && sql.charAt(i + 1) == '*') {
                i += 2;
                while (i + 1 < len && !(sql.charAt(i) == '*' && sql.charAt(i + 1) == '/')) {
                    i++;
                }
                i = Math.min(i + 2, len);
                continue;
            }
            // 字符串字面量
            if (c == '\'') {
                StringBuilder sb = new StringBuilder();
                i++;
                while (i < len) {
                    if (sql.charAt(i) == '\'') {
                        if (i + 1 < len && sql.charAt(i + 1) == '\'') {
                            sb.append('\'');
                            i += 2;
                        } else {
                            i++;
                            break;
                        }
                    } else {
                        sb.append(sql.charAt(i++));
                    }
                }
                tokens.add(new Token(TokenType.STRING_LITERAL, sb.toString(), -1));
                continue;
            }
            if (c == '?') {
                tokens.add(new Token(TokenType.PARAM, "?", paramCounter++));
                i++;
                continue;
            }
            if (c == '(') {
                tokens.add(new Token(TokenType.LPAREN, "(", -1));
                i++;
                continue;
            }
            if (c == ')') {
                tokens.add(new Token(TokenType.RPAREN, ")", -1));
                i++;
                continue;
            }
            if (c == ',') {
                tokens.add(new Token(TokenType.COMMA, ",", -1));
                i++;
                continue;
            }
            if (c == '!' || c == '<' || c == '>' || c == '=') {
                if (i + 1 < len && (sql.charAt(i + 1) == '=' || (c == '<' && sql.charAt(i + 1) == '>'))) {
                    tokens.add(new Token(TokenType.OP, sql.substring(i, i + 2), -1));
                    i += 2;
                } else {
                    tokens.add(new Token(TokenType.OP, String.valueOf(c), -1));
                    i++;
                }
                continue;
            }
            // 带引号标识符或 alias."col"
            if (c == '"' || c == '`') {
                int start = i + 1;
                i++;
                while (i < len && sql.charAt(i) != c) {
                    i++;
                }
                String ident = sql.substring(start, Math.min(i, len));
                i = Math.min(i + 1, len);
                tokens.add(new Token(TokenType.QUOTED_IDENT, ident, -1));
                continue;
            }
            // 数字字面量
            if (Character.isDigit(c)) {
                int start = i++;
                while (i < len && (Character.isDigit(sql.charAt(i)) || sql.charAt(i) == '.')) {
                    i++;
                }
                tokens.add(new Token(TokenType.NUMBER_LITERAL, sql.substring(start, i), -1));
                continue;
            }
            // 标识符（支持 a.col 或 a."col"）
            if (Character.isLetter(c) || c == '_') {
                int start = i++;
                while (i < len && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_'
                        || sql.charAt(i) == '$' || sql.charAt(i) == '.')) {
                    if (sql.charAt(i) == '.' && i + 1 < len && (sql.charAt(i + 1) == '"' || sql.charAt(i + 1) == '`')) {
                        char q = sql.charAt(i + 1);
                        i += 2;
                        while (i < len && sql.charAt(i) != q) {
                            i++;
                        }
                        i = Math.min(i + 1, len);
                        break;
                    }
                    i++;
                }
                tokens.add(new Token(TokenType.WORD, sql.substring(start, i), -1));
                continue;
            }
            i++;
        }
        return tokens;
    }

    private static boolean isPostWhereClause(String upper) {
        return "GROUP".equals(upper) || "ORDER".equals(upper) || "HAVING".equals(upper)
                || "LIMIT".equals(upper) || "UNION".equals(upper) || "FOR".equals(upper)
                || "OFFSET".equals(upper) || "FETCH".equals(upper);
    }

    public enum SqlVerb {
        SELECT, INSERT, UPDATE, DELETE, OTHER
    }

    public record ExtractedShardKey(SqlVerb verb, ShardKey shardKey) {
    }

    private enum TokenType {
        WORD, QUOTED_IDENT, STRING_LITERAL, NUMBER_LITERAL, PARAM, LPAREN, RPAREN, COMMA, OP
    }

    private record Token(TokenType type, String text, int paramIndex) {
        String upper() {
            return text.toUpperCase(Locale.ROOT);
        }
    }
}
