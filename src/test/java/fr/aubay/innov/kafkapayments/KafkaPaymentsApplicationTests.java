package fr.aubay.innov.kafkapayments;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

// Disable Kafka listeners to avoid exceptions due to missing kafka environment
// This test simply check the integrity of spring context
@SpringBootTest(
        properties = "spring.kafka.listener.auto-startup=false"
)
@ActiveProfiles("test")
class KafkaPaymentsApplicationTests {

    @Test
    void contextLoads() {
    }

}
