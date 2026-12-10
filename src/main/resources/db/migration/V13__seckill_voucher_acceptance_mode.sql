ALTER TABLE tb_seckill_voucher ADD COLUMN acceptance_mode VARCHAR(32) NOT NULL DEFAULT 'redis-handoff';
