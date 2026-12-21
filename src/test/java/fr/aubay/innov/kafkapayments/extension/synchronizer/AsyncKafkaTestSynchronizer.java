package fr.aubay.innov.kafkapayments.extension.synchronizer;

import org.mockito.Answers;
import org.mockito.stubbing.Answer;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.fail;
import static org.mockito.Mockito.doAnswer;

public class AsyncKafkaTestSynchronizer {

    private CountDownLatch latch;
    private boolean registered = false;

    public void reset(int expectedCalls) {
        this.latch = new CountDownLatch(expectedCalls);
        this.registered = false;
    }

    public void await(Runnable runnable) throws InterruptedException {
        runnable.run();
        this.await();
    }

    /**
     * Vérifie qu'un objet a été enregistré pour la synchronisation.
     * Si c'est le cas, attend jusqu'à 10 secondes la libération du latch.
     */
    public void await() throws InterruptedException {
        if (!this.registered) {
            fail("No Kafka methods registered for synchronization. Did you forget waitFor()?");
        }

        if (!this.latch.await(10, TimeUnit.SECONDS)) {
            fail("Kafka listener did not complete in time");
        }
    }

    /**
     * Initialise le blocage en attendant l'exécution d'une méthode sur l'objet pour libérer le latch
     * @param object Objet à surveiller.
     * @param <T> Type de l'objet.
     * @return Objet configuré.
     */
    public <T> T waitFor(T object) {
        return this.waitFor(object, Answers.CALLS_REAL_METHODS);
    }

    public <T> T waitFor(T object, Supplier<?> answer) {
        return this.waitFor(object, _ -> answer.get());
    }

    public <T> T waitFor(T object, Answer<?> answer) {
        this.registered = true;
        return doAnswer(invocation -> {
            final Object result = answer.answer(invocation);
            this.latch.countDown();
            return result;
        }).when(object);
    }
}
