package com.leogao.payflow;

import com.leogao.payflow.account.Account;
import com.leogao.payflow.account.AccountRepository;
import com.leogao.payflow.account.AccountService;
import com.leogao.payflow.common.ApiException;
import com.leogao.payflow.outbox.OutboxRepository;
import com.leogao.payflow.transfer.LedgerEntryRepository;
import com.leogao.payflow.transfer.TransferCommand;
import com.leogao.payflow.transfer.TransferRepository;
import com.leogao.payflow.transfer.TransferService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class TransferIntegrationTest {

    @Autowired AccountService accountService;
    @Autowired AccountRepository accounts;
    @Autowired TransferService transferService;
    @Autowired TransferRepository transfers;
    @Autowired LedgerEntryRepository ledger;
    @Autowired OutboxRepository outbox;

    @Autowired KafkaContainer kafka;
    @Value("${payflow.outbox.topic}") String topic;

    private Account funded(long amount) {
        Account a = accountService.open("test-" + UUID.randomUUID(), "USD");
        if (amount > 0) {
            transferService.transfer(UUID.randomUUID().toString(), new TransferCommand(
                    AccountService.treasuryFor("USD"), a.getId(), amount, "USD", "seed"));
        }
        return a;
    }

    private long balance(Account a) {
        return accounts.findById(a.getId()).orElseThrow().getBalance();
    }

    @Test
    void transferMovesMoneyAndWritesBalancedEntries() {
        Account alice = funded(10_000);
        Account bob = funded(0);

        transferService.transfer("k-" + UUID.randomUUID(),
                new TransferCommand(alice.getId(), bob.getId(), 2_500, "USD", "rent"));

        assertThat(balance(alice)).isEqualTo(7_500);
        assertThat(balance(bob)).isEqualTo(2_500);
        assertThat(ledger.sumByAccountId(alice.getId())).isEqualTo(7_500);
        assertThat(ledger.sumByAccountId(bob.getId())).isEqualTo(2_500);
        assertThat(ledger.sumAll()).isZero();
    }

    @Test
    void insufficientFundsIsRejectedAndNothingIsWritten() {
        Account alice = funded(100);
        Account bob = funded(0);
        long transfersBefore = transfers.count();

        assertThatThrownBy(() -> transferService.transfer("k-" + UUID.randomUUID(),
                new TransferCommand(alice.getId(), bob.getId(), 101, "USD", null)))
                .isInstanceOf(ApiException.class)
                .hasMessageContaining("cannot debit");

        assertThat(balance(alice)).isEqualTo(100);
        assertThat(transfers.count()).isEqualTo(transfersBefore);
    }

    @Test
    void replayingAnIdempotencyKeyReturnsTheOriginalTransfer() {
        Account alice = funded(1_000);
        Account bob = funded(0);
        String key = "k-" + UUID.randomUUID();
        TransferCommand cmd = new TransferCommand(alice.getId(), bob.getId(), 300, "USD", "coffee");

        TransferService.Result first = transferService.transfer(key, cmd);
        TransferService.Result second = transferService.transfer(key, cmd);

        assertThat(first.replayed()).isFalse();
        assertThat(second.replayed()).isTrue();
        assertThat(second.transfer().getId()).isEqualTo(first.transfer().getId());
        assertThat(balance(alice)).isEqualTo(700);
    }

    @Test
    void reusingAKeyWithADifferentBodyIsRejected() {
        Account alice = funded(1_000);
        Account bob = funded(0);
        String key = "k-" + UUID.randomUUID();
        transferService.transfer(key, new TransferCommand(alice.getId(), bob.getId(), 300, "USD", null));

        assertThatThrownBy(() -> transferService.transfer(key,
                new TransferCommand(alice.getId(), bob.getId(), 999, "USD", null)))
                .isInstanceOf(ApiException.class)
                .extracting(e -> ((ApiException) e).code())
                .isEqualTo("IDEMPOTENCY_KEY_REUSED");
    }

    @Test
    void concurrentRequestsWithTheSameKeyExecuteOnce() throws Exception {
        Account alice = funded(10_000);
        Account bob = funded(0);
        String key = "k-" + UUID.randomUUID();
        TransferCommand cmd = new TransferCommand(alice.getId(), bob.getId(), 1_000, "USD", null);

        List<TransferService.Result> results = runConcurrently(20, () -> transferService.transfer(key, cmd));

        assertThat(results).extracting(r -> r.transfer().getId()).containsOnly(results.get(0).transfer().getId());
        assertThat(results).filteredOn(r -> !r.replayed()).hasSize(1);
        assertThat(balance(alice)).isEqualTo(9_000);
        assertThat(balance(bob)).isEqualTo(1_000);
    }

    @Test
    void concurrentDebitsNeverOverdraw() throws Exception {
        Account alice = funded(1_000);
        Account bob = funded(0);
        AtomicInteger rejected = new AtomicInteger();

        runConcurrently(50, () -> {
            try {
                return transferService.transfer(UUID.randomUUID().toString(),
                        new TransferCommand(alice.getId(), bob.getId(), 100, "USD", null));
            } catch (ApiException e) {
                rejected.incrementAndGet();
                return null;
            }
        });

        assertThat(rejected.get()).isEqualTo(40);
        assertThat(balance(alice)).isZero();
        assertThat(balance(bob)).isEqualTo(1_000);
    }

    @Test
    void opposingTransfersDoNotDeadlock() throws Exception {
        Account alice = funded(5_000);
        Account bob = funded(5_000);

        runConcurrently(40, new Callable<TransferService.Result>() {
            final AtomicInteger n = new AtomicInteger();
            @Override
            public TransferService.Result call() {
                boolean forward = n.getAndIncrement() % 2 == 0;
                UUID from = forward ? alice.getId() : bob.getId();
                UUID to = forward ? bob.getId() : alice.getId();
                return transferService.transfer(UUID.randomUUID().toString(),
                        new TransferCommand(from, to, 10, "USD", null));
            }
        });

        assertThat(balance(alice) + balance(bob)).isEqualTo(10_000);
        assertThat(balance(alice)).isEqualTo(5_000);
    }

    @Test
    void transferEventIsRelayedToKafka() {
        Account alice = funded(1_000);
        Account bob = funded(0);
        UUID transferId = transferService.transfer("k-" + UUID.randomUUID(),
                new TransferCommand(alice.getId(), bob.getId(), 42, "USD", null)).transfer().getId();

        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Set.of(topic));
            List<ConsumerRecord<String, String>> seen = new ArrayList<>();
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(seen::add);
                return seen.stream().anyMatch(r -> r.key().equals(transferId.toString()));
            });
        }
        await().atMost(Duration.ofSeconds(10)).until(() -> outbox.countByPublishedAtIsNull() == 0);
    }

    private static <T> List<T> runConcurrently(int n, Callable<T> task) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(Math.min(n, 16));
        try {
            List<Callable<T>> tasks = new ArrayList<>();
            for (int i = 0; i < n; i++) tasks.add(task);
            List<T> out = new ArrayList<>();
            for (Future<T> f : pool.invokeAll(tasks)) out.add(f.get());
            return out;
        } finally {
            pool.shutdownNow();
        }
    }
}
