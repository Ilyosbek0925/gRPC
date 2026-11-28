package epam.grpckafka;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "grpc.port=0")
class GRpcKafkaApplicationTests {

    @Test
    void contextLoads() {
    }

}
