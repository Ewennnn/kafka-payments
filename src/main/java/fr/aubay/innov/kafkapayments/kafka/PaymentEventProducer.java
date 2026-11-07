package fr.aubay.innov.kafkapayments.kafka;

import fr.aubay.innov.kafkapayments.avro.PaymentRequested;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
public class PaymentEventProducer {

    private final KafkaTemplate<String, PaymentRequested> kafkaTemplate;

    public PaymentEventProducer(KafkaTemplate<String, PaymentRequested> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendProcessed(PaymentRequested payment) {
        this.kafkaTemplate.send(
                "payment-processed",
                payment.getPaymentId(),
                payment
        );
    }

    public void sendFailed(PaymentRequested payment) {
        this.kafkaTemplate.send(
                "payment-failed",
                payment.getPaymentId(),
                payment
        );
    }

    public CompletableFuture<SendResult<String, PaymentRequested>> produce(PaymentRequested payment) {
        return this.kafkaTemplate.send(
                "payment-events",
                payment.getPaymentId(),
                payment
        );
    }
}