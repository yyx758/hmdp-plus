package com.hmdp.mapper;

import com.hmdp.entity.SeckillVoucher;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.annotations.Select;
import java.time.LocalDateTime;
import java.util.List;

/**
 * <p>
 * 秒杀优惠券表，与优惠券是一对一关系 Mapper 接口
 * </p>
 *
 * @author 虎哥
 * @since 2022-01-04
 */
public interface SeckillVoucherMapper extends BaseMapper<SeckillVoucher> {

    @Select("SELECT voucher_id FROM tb_seckill_voucher WHERE end_time > #{cutoff}")
    List<Long> findRecentVoucherIds(@Param("cutoff") LocalDateTime cutoff);

    @Update("UPDATE tb_seckill_voucher SET stock = stock + #{changeStock}, " +
            "update_time = CURRENT_TIMESTAMP " +
            "WHERE voucher_id = #{voucherId} AND stock + #{changeStock} >= 0")
    int adjustStock(
            @Param("voucherId") Long voucherId,
            @Param("changeStock") int changeStock);
}
