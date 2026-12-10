package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.service.IVoucherOrderService;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class VoucherOrderStatusControllerTest {
    @Test
    void forwardsOptionalVoucherId() throws Exception {
        IVoucherOrderService service = mock(IVoucherOrderService.class);
        when(service.querySeckillOrderStatus(1001L, 2L)).thenReturn(Result.ok());
        when(service.querySeckillOrderStatus(1001L, null)).thenReturn(Result.ok());
        VoucherOrderController controller = new VoucherOrderController();
        ReflectionTestUtils.setField(controller, "voucherOrderService", service);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller).build();
        mvc.perform(get("/voucher-order/seckill/status/1001").param("voucherId", "2"))
                .andExpect(status().isOk());
        mvc.perform(get("/voucher-order/seckill/status/1001")).andExpect(status().isOk());
        verify(service).querySeckillOrderStatus(1001L, 2L);
        verify(service).querySeckillOrderStatus(1001L, null);
    }
}
