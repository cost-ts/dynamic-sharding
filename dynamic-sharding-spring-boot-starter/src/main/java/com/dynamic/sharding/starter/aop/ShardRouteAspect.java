package com.dynamic.sharding.starter.aop;

import com.dynamic.sharding.core.context.ShardRouteContext;
import com.dynamic.sharding.core.model.ShardKey;
import com.dynamic.sharding.core.service.ShardRouteService;
import com.dynamic.sharding.starter.annotation.ShardRoute;
import com.dynamic.sharding.starter.annotation.ShardRouteMode;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.core.DefaultParameterNameDiscoverer;
import org.springframework.core.ParameterNameDiscoverer;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.ExpressionParser;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.StandardEvaluationContext;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * {@link ShardRoute} 注解 AOP 切面：基于 SpEL 解析单列/多列分表键值并自动管理 {@link ShardRouteContext} 生命周期。
 */
@Aspect
public class ShardRouteAspect {

    private final ShardRouteService routeService;
    private final ExpressionParser parser = new SpelExpressionParser();
    private final ParameterNameDiscoverer nameDiscoverer = new DefaultParameterNameDiscoverer();
    private final ConcurrentHashMap<String, Expression> expressionCache = new ConcurrentHashMap<>();

    public ShardRouteAspect(ShardRouteService routeService) {
        this.routeService = routeService;
    }

    @Around("@annotation(shardRoute)")
    public Object around(ProceedingJoinPoint joinPoint, ShardRoute shardRoute) throws Throwable {
        if (!routeService.isEnabled()) {
            return joinPoint.proceed();
        }
        MethodSignature signature = (MethodSignature) joinPoint.getSignature();
        Method method = signature.getMethod();
        EvaluationContext evalContext = buildEvaluationContext(method, joinPoint.getArgs());

        List<Object> keyValues = new ArrayList<>(shardRoute.keys().length);
        for (String exprStr : shardRoute.keys()) {
            Object val = evalExpression(exprStr, evalContext);
            if (val == null) {
                throw new IllegalArgumentException("@ShardRoute 解析到空分表键值: table="
                        + shardRoute.table() + ", expr=" + exprStr + ", method=" + method.getName());
            }
            keyValues.add(val);
        }
        ShardKey shardKey = ShardKey.ofList(keyValues);

        String physicalTable;
        if (shardRoute.mode() == ShardRouteMode.ENSURE_ACTIVE) {
            long estRows = resolveEstimatedRows(shardRoute.estimatedRows(), evalContext);
            physicalTable = routeService.resolveOrCreateTable(shardRoute.table(), shardKey, estRows);
            try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(shardRoute.table(), physicalTable)) {
                Object result = joinPoint.proceed();
                if (estRows > 0L) {
                    routeService.recordRowsWritten(shardRoute.table(), shardKey, physicalTable, estRows);
                }
                return result;
            }
        }

        Optional<String> existing = routeService.findExistingTable(shardRoute.table(), shardKey);
        if (existing.isEmpty()) {
            return emptyResultForReturnType(method.getReturnType());
        }
        try (ShardRouteContext.Scope ignored = ShardRouteContext.bind(shardRoute.table(), existing.get())) {
            return joinPoint.proceed();
        }
    }

    private EvaluationContext buildEvaluationContext(Method method, Object[] args) {
        StandardEvaluationContext context = new StandardEvaluationContext();
        String[] paramNames = nameDiscoverer.getParameterNames(method);
        if (paramNames != null) {
            for (int i = 0; i < paramNames.length && i < args.length; i++) {
                context.setVariable(paramNames[i], args[i]);
            }
        }
        for (int i = 0; i < args.length; i++) {
            context.setVariable("p" + i, args[i]);
            context.setVariable("a" + i, args[i]);
        }
        return context;
    }

    private Object evalExpression(String exprStr, EvaluationContext context) {
        Expression expression = expressionCache.computeIfAbsent(exprStr, parser::parseExpression);
        return expression.getValue(context);
    }

    private long resolveEstimatedRows(String exprStr, EvaluationContext context) {
        if (exprStr == null || exprStr.isBlank()) {
            return 0L;
        }
        Object val = evalExpression(exprStr, context);
        if (val instanceof Number number) {
            return Math.max(number.longValue(), 0L);
        }
        if (val instanceof Collection<?> col) {
            return col.size();
        }
        return 0L;
    }

    private Object emptyResultForReturnType(Class<?> returnType) {
        if (returnType == void.class || returnType == Void.class) {
            return null;
        }
        if (List.class.isAssignableFrom(returnType)) {
            return Collections.emptyList();
        }
        if (Set.class.isAssignableFrom(returnType)) {
            return Collections.emptySet();
        }
        if (Map.class.isAssignableFrom(returnType)) {
            return Collections.emptyMap();
        }
        if (Optional.class.isAssignableFrom(returnType)) {
            return Optional.empty();
        }
        if (returnType == int.class || returnType == Integer.class) {
            return 0;
        }
        if (returnType == long.class || returnType == Long.class) {
            return 0L;
        }
        if (returnType == boolean.class || returnType == Boolean.class) {
            return false;
        }
        return null;
    }
}
