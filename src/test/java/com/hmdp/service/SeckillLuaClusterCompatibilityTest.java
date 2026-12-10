package com.hmdp.service;

import com.hmdp.utils.SeckillKeys;
import org.junit.jupiter.api.Test;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SeckillLuaClusterCompatibilityTest {
    @Test
    void autoIssueKeysShareVoucherHashtagAndFollowScriptOrder() {
        long voucherId = 123456789L;
        List<String> keys = SeckillKeys.autoIssueKeys(voucherId);
        assertEquals(List.of(
                "seckill:{123456789}:stock", "seckill:{123456789}:buyers",
                "seckill:{123456789}:subscribe:users", "seckill:{123456789}:subscribe:queue",
                "seckill:{123456789}:subscribe:status", "seckill:{123456789}:handoff",
                "seckill:{123456789}:recovery", "seckill:{123456789}:accepted",
                "seckill:{123456789}:accepted:user", "seckill:{123456789}:accepted:audit"), keys);
        assertTrue(keys.stream().allMatch(key -> key.contains("{" + voucherId + "}")));
    }

    @Test
    void scriptsDoNotConstructSeckillKeys() throws Exception {
        List<String> files = List.of("seckill.lua", "lua/seckill_auto_issue.lua", "lua/seckill_rebuild.lua",
                "lua/seckill_recovery_renew.lua", "lua/seckill_recovery_unlock.lua",
                "lua/seckill_receipt_audit_claim.lua", "lua/seckill_receipt_cleanup.lua",
                "lua/seckill_receipt_terminal.lua", "lua/seckill_handoff_complete.lua",
                "lua/seckill_handoff_quarantine.lua", "lua/seckill_cancel.lua",
                "lua/seckill_cancel_rollback.lua", "lua/seckill_access_token_issue.lua",
                "lua/seckill_access_token_consume.lua");
        for (String file : files) {
            String text = Files.readString(Path.of("src/main/resources", file));
            assertFalse(text.contains("'seckill:") || text.contains("\"seckill:"), file);
        }
    }
}
