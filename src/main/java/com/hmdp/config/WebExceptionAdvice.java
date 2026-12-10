package com.hmdp.config;

import com.hmdp.dto.Result;
import com.hmdp.exception.BusinessException;
import com.hmdp.exception.SeckillRateLimitException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ResponseStatusException;

@Slf4j
@RestControllerAdvice
public class WebExceptionAdvice {

    @ExceptionHandler(BusinessException.class)
    public Result handleBusinessException(BusinessException e) {
        return Result.fail(e.getMessage());
    }

    @ResponseStatus(HttpStatus.TOO_MANY_REQUESTS)
    @ExceptionHandler(SeckillRateLimitException.class)
    public Result handleSeckillRateLimitException(SeckillRateLimitException e) {
        log.warn("Seckill request rejected by rate limiter: {}", e.getMessage());
        return Result.fail(e.getMessage());
    }

    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<Result> handleResponseStatusException(ResponseStatusException e) {
        String reason = e.getReason();
        if (reason == null || reason.isBlank()) {
            HttpStatus status = HttpStatus.resolve(e.getStatusCode().value());
            reason = status != null ? status.getReasonPhrase() : String.valueOf(e.getStatusCode().value());
        }
        if (e.getStatusCode().is5xxServerError()) {
            log.warn("Request failed with status {}: {}", e.getStatusCode().value(), reason);
        }
        return ResponseEntity.status(e.getStatusCode()).body(Result.fail(reason));
    }

    @ExceptionHandler(RuntimeException.class)
    public Result handleRuntimeException(RuntimeException e) {
        log.error(e.toString(), e);
        return Result.fail("服务器异常");
    }
}
