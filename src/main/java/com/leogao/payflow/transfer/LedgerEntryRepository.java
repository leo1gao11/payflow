package com.leogao.payflow.transfer;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface LedgerEntryRepository extends JpaRepository<LedgerEntry, Long> {

    List<LedgerEntry> findByAccountIdOrderByIdDesc(UUID accountId, Pageable pageable);

    @Query("select coalesce(sum(e.amount), 0L) from LedgerEntry e where e.accountId = :accountId")
    long sumByAccountId(@Param("accountId") UUID accountId);

    @Query("select coalesce(sum(e.amount), 0L) from LedgerEntry e")
    long sumAll();
}
