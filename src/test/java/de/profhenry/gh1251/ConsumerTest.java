package de.profhenry.gh1251;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.function.Consumer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.solace.Service;
import org.testcontainers.solace.SolaceContainer;
import org.testcontainers.utility.DockerImageName;

import com.github.dockerjava.api.model.Ulimit;

@SpringBootTest
@Testcontainers
@EnableAutoConfiguration
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class ConsumerTest {

	@Container
	private static SolaceContainer solaceContainer =
			new SolaceContainer(DockerImageName.parse("solace/solace-pubsub-standard").withTag("10.11"))
					.withCredentials("test", "test")
					.withExposedPorts(Service.SMF.getPort())
					.withStartupTimeout(Duration.ofSeconds(120))
					.withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withUlimits(new Ulimit[] {
							new Ulimit("nofile", 2448L, 1048576L)
					}));

	@Autowired
	private StreamBridge streamBridge;

	private static Object consumedMessage;

	@DynamicPropertySource
	static void registerProperties(DynamicPropertyRegistry aRegistry) {
		aRegistry.add("solace.java.host", () -> solaceContainer.getOrigin(Service.SMF));
	}

	@Configuration
	public static class TestConfiguration {

		@Bean
		Consumer<String> consumer1() {
			return new Consumer1();
		}

		@Bean
		Consumer2<Integer> consumer2() {
			return new Consumer2<Integer>();
		}

		@Bean
		Consumer3<String> consumer3() {
			return new Consumer3<>();
		}
	}

	@BeforeEach
	void setup() {
		consumedMessage = null;
	}

	static class Consumer1 implements Consumer<String> {

		@Override
		public void accept(String message) {
			System.out.println("Received message: " + message);
			consumedMessage = message;
		}
	}

	static class Consumer2<E> implements Consumer<String> {

		@Override
		public void accept(String message) {
			System.out.println("Received message: " + message);
			consumedMessage = message;
		}
	}

	static class Consumer3<E> implements Consumer<E> {

		@Override
		public void accept(E message) {
			System.out.println("Received message: " + message);
			consumedMessage = message;
		}
	}

	@Test
	void testConsumer1() throws InterruptedException {
		// this works in all versions

		streamBridge.send("producer1", "Message 1");

		Awaitility.await().untilAsserted(() -> {
			assertThat(consumedMessage).isEqualTo("Message 1");
		});
	}

	@Test
	void testConsumer2() throws InterruptedException {
		// This works does work with spring-cloud-dependencies 2024.0.1
		// This does no longer work in spring-cloud-dependencies 2024.0.2 and 2025.0.0
		// caused by GH-1251

		streamBridge.send("producer2", "Message 2");

		Awaitility.await().untilAsserted(() -> {
			assertThat(consumedMessage).isEqualTo("Message 2");
		});
	}

	@Test
	void testConsumer3() throws InterruptedException {
		// This works does not work with spring-cloud-dependencies 2024.0.1 and was the trigger for GH-1251
		// and was fixed in spring-cloud-dependencies 2024.0.2 and 2025.0.0

		streamBridge.send("producer3", "Message 3");

		Awaitility.await().untilAsserted(() -> {
			assertThat(consumedMessage).isEqualTo("Message 3");
		});
	}
}
