package fr.aubay.innov.kafkapayments.kafka;

import fr.aubay.innov.kafkapayments.avro.PaymentRequested;
import fr.aubay.innov.kafkapayments.extension.synchronizer.AsyncKafkaIntegrationExtension;
import fr.aubay.innov.kafkapayments.extension.synchronizer.AsyncKafkaTestSynchronizer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Instant;
import java.util.UUID;

import static org.mockito.Mockito.verify;

@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 3,
        topics = {
                "payment-events",
                "payment-processed",
                "payment-failed"
        }
)
@ExtendWith(AsyncKafkaIntegrationExtension.class)
class PaymentEventConsumerIT {

    private static final Instant FIXED_INSTANT = Instant.parse("2026-12-18T12:00:00Z");

    @Autowired
    private KafkaTemplate<String, PaymentRequested> kafkaTemplate;

    @MockitoSpyBean
    private PaymentEventProducer paymentEventProducer;

    @BeforeAll
    static void configureAvroSecurity() {
        System.setProperty(
                "org.apache.avro.SERIALIZABLE_PACKAGES", "fr.aubay.innov.kafkapayments.avro"
        );
    }

    @Test
    void shouldConsumePaymentEvents(AsyncKafkaTestSynchronizer synchronizer) throws Exception {
        // Given
        PaymentRequested payment = PaymentRequested.newBuilder()
                .setPaymentId(UUID.randomUUID().toString())
                .setCustomerId("CUSTOMER-123")
                .setAmountInMinorUnits(15000L)
                .setCurrency("EUR")
                .setRequestedAt(FIXED_INSTANT)
                .build();
        synchronizer.waitFor(paymentEventProducer).sendProcessed(payment);

        // When
        synchronizer.await(() -> this.kafkaTemplate.send("payment-events", payment));

        // Then
        verify(this.paymentEventProducer).sendProcessed(payment);
    }
}
