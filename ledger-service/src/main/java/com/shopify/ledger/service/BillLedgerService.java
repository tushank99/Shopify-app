package com.shopify.ledger.service;

import com.shopify.ledger.event.BillIssuedEvent;
import com.shopify.ledger.repository.BillEntryRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class BillLedgerService {

    private final BillEntryRepository bills;

    public BillLedgerService(BillEntryRepository bills) {
        this.bills = bills;
    }

    /**
     * Writes the bill exactly once per eventId (INSERT ... ON CONFLICT (event_id) DO NOTHING).
     * 0 rows => duplicate delivery or replay: nothing changes and the caller commits the offset.
     * A conflict on bill_id under a different eventId propagates as DataIntegrityViolationException;
     * the listener turns that into DUPLICATE_BILL.
     */
    @Transactional
    public IngestionOutcome ingest(BillIssuedEvent e) {
        int inserted = bills.insertIgnore(e.eventId(), e.billId(), e.meterId(), e.periodStart(), e.periodEnd(),
                e.revision(), e.kind(), e.peakKwh(), e.offpeakKwh(), e.amount(), e.currency(), e.issuedAt());
        return inserted == 0 ? IngestionOutcome.DUPLICATE_EVENT : IngestionOutcome.INSERTED;
    }
}
