package com.mapr.health;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.MapContext;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.ReduceContext;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.map.WrappedMapper;
import org.apache.hadoop.mapreduce.lib.reduce.WrappedReducer;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Lightweight in-memory Hadoop Context harness for unit-testing Mappers and Reducers
 * without requiring a cluster or mocking framework.
 */
public final class MapReduceTestHarness {

    private MapReduceTestHarness() {
    }

    public static final class CapturedContext<K, V> {
        private final List<Map.Entry<K, V>> outputs = new ArrayList<>();
        private final Counters counters = new Counters();

        public List<Map.Entry<K, V>> outputs() {
            return outputs;
        }

        public long counter(String group, String name) {
            return counters.findCounter(group, name).getValue();
        }
    }

    @SuppressWarnings("unchecked")
    public static <KI, VI, KO, VO> Mapper<KI, VI, KO, VO>.Context mapContext(
            CapturedContext<KO, VO> captured) {
        MapContext<KI, VI, KO, VO> delegate = (MapContext<KI, VI, KO, VO>) Proxy.newProxyInstance(
                MapReduceTestHarness.class.getClassLoader(),
                new Class<?>[]{MapContext.class},
                handlerFor(captured));
        return new WrappedMapper<KI, VI, KO, VO>().getMapContext(delegate);
    }

    @SuppressWarnings("unchecked")
    public static <KI, VI, KO, VO> Reducer<KI, VI, KO, VO>.Context reduceContext(
            CapturedContext<KO, VO> captured) {
        ReduceContext<KI, VI, KO, VO> delegate = (ReduceContext<KI, VI, KO, VO>) Proxy.newProxyInstance(
                MapReduceTestHarness.class.getClassLoader(),
                new Class<?>[]{ReduceContext.class},
                handlerFor(captured));
        return new WrappedReducer<KI, VI, KO, VO>().getReducerContext(delegate);
    }

    @SuppressWarnings("unchecked")
    private static <KO, VO> InvocationHandler handlerFor(CapturedContext<KO, VO> captured) {
        Configuration conf = new Configuration(false);
        return (Object proxy, Method method, Object[] args) -> {
            String name = method.getName();
            if ("write".equals(name)) {
                captured.outputs.add(new AbstractMap.SimpleImmutableEntry<>(
                        copyValue((KO) args[0]), copyValue((VO) args[1])));
                return null;
            }
            if ("getCounter".equals(name)) {
                if (args.length == 2 && args[0] instanceof String && args[1] instanceof String) {
                    return captured.counters.findCounter((String) args[0], (String) args[1]);
                }
                if (args.length == 1 && args[0] instanceof Enum<?>) {
                    return captured.counters.findCounter((Enum<?>) args[0]);
                }
                return null;
            }
            if ("getConfiguration".equals(name)) {
                return conf;
            }
            return defaultReturnValue(method.getReturnType());
        };
    }

    @SuppressWarnings("unchecked")
    private static <T> T copyValue(T value) {
        if (value instanceof Text) {
            return (T) new Text((Text) value);
        }
        return value;
    }

    private static Object defaultReturnValue(Class<?> returnType) {
        if (returnType == boolean.class) {
            return false;
        }
        if (returnType == int.class) {
            return 0;
        }
        if (returnType == long.class) {
            return 0L;
        }
        if (returnType == float.class) {
            return 0.0f;
        }
        if (returnType == double.class) {
            return 0.0d;
        }
        return null;
    }
}
