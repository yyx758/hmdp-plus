package com.hmdp.utils;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.LOGIN_USER_KEY;
import static com.hmdp.utils.RedisConstants.LOGIN_USER_TTL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

class RefreshTokenInterceptorTest {
    @AfterEach
    void clearUser() { UserHolder.removeUser(); }

    @Test
    void continuesWithUserWhenTtlRefreshFails() throws Exception {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        HashOperations<String, Object, Object> hashes = mock(HashOperations.class);
        HttpServletRequest request = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);
        when(request.getHeader("authorization")).thenReturn("token");
        when(redis.opsForHash()).thenReturn(hashes);
        when(hashes.entries(LOGIN_USER_KEY + "token")).thenReturn(Map.of("id", "42", "nickName", "user"));
        when(redis.expire(LOGIN_USER_KEY + "token", LOGIN_USER_TTL, TimeUnit.MINUTES))
                .thenThrow(new DataAccessResourceFailureException("Redis refused write"));

        assertTrue(new RefreshTokenInterceptor(redis).preHandle(request, response, new Object()));
        assertEquals(42L, UserHolder.getUser().getId());
        assertEquals("user", UserHolder.getUser().getNickName());
    }
}
