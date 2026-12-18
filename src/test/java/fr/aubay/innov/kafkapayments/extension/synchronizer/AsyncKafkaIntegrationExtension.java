package fr.aubay.innov.kafkapayments.extension.synchronizer;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.*;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.junit.jupiter.SpringExtension;

public class AsyncKafkaIntegrationExtension implements BeforeEachCallback, ParameterResolver {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(AsyncKafkaIntegrationExtension.class);

    @Override
    public void beforeEach(@NonNull ExtensionContext context) {
        final ApplicationContext applicationContext = SpringExtension.getApplicationContext(context);
        final KafkaListenerEndpointRegistry registry = applicationContext.getBean(KafkaListenerEndpointRegistry.class);

        registry.getListenerContainers().forEach(container ->
                ContainerTestUtils.waitForAssignment(container, 3)
        );

        getSynchronizer(context).reset(1);
    }

    @Override
    public boolean supportsParameter(ParameterContext parameterContext, @NonNull ExtensionContext extensionContext) throws ParameterResolutionException {
        return parameterContext.getParameter().getType().equals(AsyncKafkaTestSynchronizer.class);
    }

    @Override
    public @Nullable Object resolveParameter(@NonNull ParameterContext parameterContext, @NonNull ExtensionContext extensionContext) throws ParameterResolutionException {
        return getSynchronizer(extensionContext);
    }

    private AsyncKafkaTestSynchronizer getSynchronizer(ExtensionContext context) {
        return context.getStore(NAMESPACE).computeIfAbsent(
                AsyncKafkaTestSynchronizer.class,
                _ -> new AsyncKafkaTestSynchronizer(),
                AsyncKafkaTestSynchronizer.class
        );
    }
}
