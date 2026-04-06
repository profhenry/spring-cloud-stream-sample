package de.profhenry.gh1340;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.function.Consumer;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.binder.test.InputDestination;
import org.springframework.cloud.stream.binder.test.TestChannelBinderConfiguration;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

@SpringBootTest(classes = {
		TestChannelBinderConfiguration.class, ConsumerTest.TestConfiguration.class
})
@EnableAutoConfiguration
public class ConsumerTest {

	@Autowired
	private StreamBridge streamBridge;

	private static Object consumedMessagePayload;

	@Autowired
	private InputDestination inputDestination;

	static abstract class AbstractConsumer<M> implements Consumer<M> {
	}

	static class MyConsumer<E> extends AbstractConsumer<Message<E>> {

		@Override
		public void accept(Message<E> aMessage) {
			consumedMessagePayload = aMessage.getPayload();
			System.out.println("Receiver message with payload: " + aMessage.getPayload().toString());
		}
	}

	@Configuration
	public static class TestConfiguration {

		@Bean
		MyConsumer<String> consumer() {
			return new MyConsumer<>();
		}
	}

	@Test
	void testConsumer() {
		inputDestination.send(new GenericMessage<>("Hello World!"), "topic");
		assertEquals("Hello World!", consumedMessagePayload);
	}
}
