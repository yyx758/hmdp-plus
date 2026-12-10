package com.hmdp.service;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisScriptingCommands;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.connection.lettuce.LettuceConnection;
import io.lettuce.core.output.CommandOutput;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.mockito.AdditionalMatchers.aryEq;

class SeckillAcceptanceRedisExecutorTest {
    @Test
    void disabledWaitDoesNotIssueCommand() {
        SeckillAcceptanceRedisExecutor executor = new SeckillAcceptanceRedisExecutor(new RedisProperties(), 0, 50);
        RedisConnection connection = mock(RedisConnection.class);
        RedisScriptingCommands scripting = mock(RedisScriptingCommands.class);
        when(connection.scriptingCommands()).thenReturn(scripting);
        when(scripting.evalSha(anyString(), eq(ReturnType.INTEGER), eq(1), any(byte[][].class))).thenReturn(0L);
        DefaultRedisScript<Long> script = new DefaultRedisScript<>("return 0", Long.class);
        var result = executor.executeOnConnection(connection, script, 1, new byte[][] { {1} });
        assertEquals(0L, result.luaCode());
        assertEquals(-1, result.replicasAcked());
        verify(connection, never()).execute(eq("WAIT"), any(byte[][].class));
    }

    @Test
    void scriptAndWaitUseTheSameConnectionInOrder() {
        SeckillAcceptanceRedisExecutor executor = new SeckillAcceptanceRedisExecutor(new RedisProperties(), 1, 50);
        LettuceConnection connection = mock(LettuceConnection.class);
        RedisScriptingCommands scripting = mock(RedisScriptingCommands.class);
        when(connection.scriptingCommands()).thenReturn(scripting);
        when(scripting.evalSha(anyString(), eq(ReturnType.INTEGER), eq(1), any(byte[][].class))).thenReturn(0L);
        when(connection.execute(eq("WAIT"), any(CommandOutput.class), any(byte[].class), any(byte[].class)))
                .thenReturn(1L);
        var result = executor.executeOnConnection(connection, new DefaultRedisScript<>("return 0", Long.class),
                1, new byte[][] { {1} });
        assertEquals(1, result.replicasAcked());
        var order = inOrder(scripting, connection);
        order.verify(scripting).evalSha(anyString(), eq(ReturnType.INTEGER), eq(1), any(byte[][].class));
        order.verify(connection).execute(eq("WAIT"), any(CommandOutput.class),
                aryEq("1".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                aryEq("50".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    @Test
    void missingScriptFallsBackOnSameConnection() {
        SeckillAcceptanceRedisExecutor executor = new SeckillAcceptanceRedisExecutor(new RedisProperties(), 0, 50);
        RedisConnection connection = mock(RedisConnection.class);
        RedisScriptingCommands scripting = mock(RedisScriptingCommands.class);
        when(connection.scriptingCommands()).thenReturn(scripting);
        when(scripting.evalSha(anyString(), eq(ReturnType.INTEGER), eq(1), any(byte[][].class)))
                .thenThrow(new IllegalStateException("NOSCRIPT missing"));
        when(scripting.eval(any(byte[].class), eq(ReturnType.INTEGER), eq(1), any(byte[][].class))).thenReturn(0L);
        var result = executor.executeOnConnection(connection, new DefaultRedisScript<>("return 0", Long.class),
                1, new byte[][] { {1} });
        assertEquals(0L, result.luaCode());
        verify(scripting).eval(any(byte[].class), eq(ReturnType.INTEGER), eq(1), any(byte[][].class));
    }
}
