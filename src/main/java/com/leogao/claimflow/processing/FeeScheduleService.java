package com.leogao.claimflow.processing;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Optional;

@Service
public class FeeScheduleService {

    private final JdbcClient jdbc;

    public FeeScheduleService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Maximum amount the plan allows for a procedure code, if the code is covered. */
    public Optional<BigDecimal> maxAllowed(String procedureCode) {
        return jdbc.sql("select max_allowed from fee_schedule where procedure_code = :code")
                .param("code", procedureCode)
                .query(BigDecimal.class)
                .optional();
    }
}
