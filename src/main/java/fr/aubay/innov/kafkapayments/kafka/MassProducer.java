package fr.aubay.innov.kafkapayments.kafka;

import fr.aubay.innov.kafkapayments.avro.PaymentRequested;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Component
@Profile("mass-producer")
public class MassProducer implements ApplicationRunner {

    private static final Logger LOG = LoggerFactory.getLogger(MassProducer.class);

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int MESSAGES_COUNT = 100_000;
    private static final int BATCH_SIZE = 500;

    private final PaymentEventProducer paymentEventProducer;

    public MassProducer(PaymentEventProducer paymentEventProducer) {
        this.paymentEventProducer = paymentEventProducer;
    }

    @Override
    public void run(@NonNull ApplicationArguments args) {
        LOG.warn("Mass producer started, make sure you are using tests kafka topics and not production ones!");
        final List<CompletableFuture<SendResult<String, PaymentRequested>>> futures = new ArrayList<>();

        for (int i = 0; i < MESSAGES_COUNT; i++) {
            final PaymentRequested payment = this.generatePayment();

            futures.add(this.paymentEventProducer.produce(payment));

            if (futures.size() >= BATCH_SIZE) {
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                        .thenRun(() -> LOG.info("Successfully send {} messages", futures.size()))
                        .join();
                futures.clear();
            }
        }
    }

    private PaymentRequested generatePayment() {
        return PaymentRequested.newBuilder()
                .setPaymentId(UUID.randomUUID().toString())
                .setCustomerId("CUSTOMER-" + RANDOM.nextInt(1, 1001))
                .setAmountInMinorUnits(RANDOM.nextLong(100, 500_000))
                .setCurrency("EUR")
                .setRequestedAt(Instant.now())
                .build();
    }
}
