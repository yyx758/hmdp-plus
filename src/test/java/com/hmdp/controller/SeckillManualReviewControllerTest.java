package com.hmdp.controller;

import com.hmdp.dto.SeckillManualRetryDTO;
import com.hmdp.dto.UserDTO;
import com.hmdp.service.SeckillAcceptedOrderRecoveryService;
import com.hmdp.service.SeckillOrderReconciliationService;
import com.hmdp.service.SeckillReconcileOutcome;
import com.hmdp.utils.UserHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SeckillManualReviewControllerTest {

    private final SeckillAcceptedOrderRecoveryService recoveryService =
            Mockito.mock(SeckillAcceptedOrderRecoveryService.class);

    private final SeckillOrderReconciliationService reconciliationService =
            Mockito.mock(SeckillOrderReconciliationService.class);

    @AfterEach
    void tearDown() {
        UserHolder.removeUser();
    }

    @Test
    void operatorApiIsDisabledWithoutConfiguredToken() {
        SeckillManualReviewController controller =
                new SeckillManualReviewController(recoveryService, reconciliationService, "");

        ResponseStatusException error = assertThrows(ResponseStatusException.class,
                () -> controller.retry(1001L, "any", request()));

        assertEquals(HttpStatus.NOT_FOUND, error.getStatusCode());
        Mockito.verifyNoInteractions(recoveryService);
    }

    @Test
    void operatorApiRequiresTokenAndLogin() {
        SeckillManualReviewController controller =
                new SeckillManualReviewController(recoveryService, reconciliationService, "secret");

        ResponseStatusException wrongToken = assertThrows(ResponseStatusException.class,
                () -> controller.retry(1001L, "wrong", request()));
        ResponseStatusException noLogin = assertThrows(ResponseStatusException.class,
                () -> controller.retry(1001L, "secret", request()));

        assertEquals(HttpStatus.FORBIDDEN, wrongToken.getStatusCode());
        assertEquals(HttpStatus.UNAUTHORIZED, noLogin.getStatusCode());
        Mockito.verifyNoInteractions(recoveryService);
    }

    @Test
    void authorizedOperatorActionsAreAuditedByService() {
        SeckillManualReviewController controller =
                new SeckillManualReviewController(recoveryService, reconciliationService, "secret");
        UserDTO user = new UserDTO();
        user.setId(9L);
        UserHolder.saveUser(user);

        controller.retry(1001L, "secret", request());
        controller.confirmCompleted(1001L, "secret", request());
        controller.requestFailureReview(1001L, "secret", request());

        Mockito.verify(recoveryService).retryManualReview(1001L, 9L, "checked");
        Mockito.verify(recoveryService).confirmCompleted(1001L, 9L, "checked");
        Mockito.verify(recoveryService).requestFailureReview(1001L, 9L, "checked");
    }

    @Test
    void reconciliationRequiresConfiguredTokenAndLogin() {
        SeckillManualReviewController disabled =
                new SeckillManualReviewController(recoveryService, reconciliationService, "");
        SeckillManualReviewController controller =
                new SeckillManualReviewController(recoveryService, reconciliationService, "secret");

        assertEquals(HttpStatus.NOT_FOUND, assertThrows(ResponseStatusException.class,
                () -> disabled.reconcileVoucher(2L, "secret")).getStatusCode());
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(ResponseStatusException.class,
                () -> controller.reconcileVoucher(2L, "wrong")).getStatusCode());
        assertEquals(HttpStatus.UNAUTHORIZED, assertThrows(ResponseStatusException.class,
                () -> controller.reconcileVoucher(2L, "secret")).getStatusCode());
        Mockito.verifyNoInteractions(reconciliationService);
    }

    @Test
    void authorizedReconciliationReturnsOutcome() {
        SeckillManualReviewController controller =
                new SeckillManualReviewController(recoveryService, reconciliationService, "secret");
        UserDTO user = new UserDTO();
        user.setId(9L);
        UserHolder.saveUser(user);
        Mockito.when(reconciliationService.reconcileVoucher(2L)).thenReturn(SeckillReconcileOutcome.ABORTED);

        assertEquals("ABORTED", controller.reconcileVoucher(2L, "secret").getData());
        Mockito.verify(reconciliationService).reconcileVoucher(2L);
    }

    private SeckillManualRetryDTO request() {
        SeckillManualRetryDTO dto = new SeckillManualRetryDTO();
        dto.setReason("checked");
        return dto;
    }
}
