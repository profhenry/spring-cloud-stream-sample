package de.profhenry.gh1340;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.binder.test.OutputDestination;
import org.springframework.cloud.stream.binder.test.TestChannelBinderConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

@SpringBootTest(classes = {
		TestChannelBinderConfiguration.class, SupplierTest.TestConfiguration.class
})
@EnableAutoConfiguration
public class SupplierTest {

	@Autowired
	private OutputDestination outputDestination;

	static abstract class AbstractProducer<M> implements Supplier<M> {
	}

	static class Producer<E> extends AbstractProducer<Message<E>> {

		private final E element;

		Producer(E anElement) {
			element = anElement;
		}

		@Override
		public Message<E> get() {
			return new GenericMessage<>(element);
		}
	}

	@Configuration
	public static class TestConfiguration {

		@Bean
		Producer<String> producer() {
			return new Producer<>("Hello World!");
		}
	}

	@Test
	void testProducer() {
		Message<byte[]> message = outputDestination.receive(5000L, "topic");
		assertNotNull(message, "Should have received a message on topic");
		String payload = new String(message.getPayload());
		assertEquals("Hello World!", payload);
	}
}
