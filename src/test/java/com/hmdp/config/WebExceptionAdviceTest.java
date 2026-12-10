package com.hmdp.config;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class WebExceptionAdviceTest {
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new TestController())
            .setControllerAdvice(new WebExceptionAdvice())
            .build();

    @Test
    void responseStatusExceptionsKeepTheirStatusAndReasonWithoutLoggingClientErrors() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(WebExceptionAdvice.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            mvc.perform(get("/forbidden"))
                    .andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.success").value(false))
                    .andExpect(jsonPath("$.errorMsg").value("Access denied"));
            mvc.perform(get("/not-found"))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.errorMsg").value("Not Found"));
            mvc.perform(get("/unknown"))
                    .andExpect(status().is(499))
                    .andExpect(jsonPath("$.errorMsg").value("499"));
            assertTrue(appender.list.isEmpty());
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    void responseStatusServerErrorsAreLoggedAtWarn() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(WebExceptionAdvice.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            mvc.perform(get("/unavailable"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.errorMsg").value("Service Unavailable"));
            assertEquals(1, appender.list.size());
            assertEquals(Level.WARN, appender.list.get(0).getLevel());
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    void otherRuntimeExceptionsKeepExistingBehavior() throws Exception {
        mvc.perform(get("/runtime"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorMsg").value("\u670d\u52a1\u5668\u5f02\u5e38"));
    }

    @RestController
    static class TestController {
        @GetMapping("/forbidden")
        void forbidden() {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Access denied");
        }

        @GetMapping("/not-found")
        void notFound() {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "  ");
        }

        @GetMapping("/unknown")
        void unknown() {
            throw new ResponseStatusException(HttpStatusCode.valueOf(499));
        }

        @GetMapping("/unavailable")
        void unavailable() {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
        }

        @GetMapping("/runtime")
        void runtime() {
            throw new RuntimeException("unexpected");
        }
    }
}
