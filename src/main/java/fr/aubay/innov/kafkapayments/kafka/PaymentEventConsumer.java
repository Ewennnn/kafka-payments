package fr.aubay.innov.kafkapayments.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import fr.aubay.innov.kafkapayments.avro.PaymentRequested;

import java.security.SecureRandom;

@Component
public class PaymentEventConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(PaymentEventConsumer.class);
    private static final SecureRandom RANDOM = new SecureRandom();

    private final PaymentEventProducer paymentEventProducer;

    public PaymentEventConsumer(PaymentEventProducer paymentEventProducer) {
        this.paymentEventProducer = paymentEventProducer;
    }

    @KafkaListener(topics = "payment-events", groupId = "payment-processor")
    public void consumer(PaymentRequested payment) {
        final boolean failed = RANDOM.nextDouble() < 0.0001; // 0.01%

        if (failed) {
            this.paymentEventProducer.sendFailed(payment);
        } else {
            this.paymentEventProducer.sendProcessed(payment);
        }
    }

    @KafkaListener(topics = "payment-failed", groupId = "payment-processor")
    public void consumerFailed(PaymentRequested payment) {
        LOG.error("Payment failed: {}", payment);
    }
}
